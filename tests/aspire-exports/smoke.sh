#!/usr/bin/env bash
set -euo pipefail

work=$(mktemp -d)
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
export HOME="$work" USERPROFILE="$work" APPDATA="$work/roaming" LOCALAPPDATA="$work/local"
export DOTNET_CLI_HOME="$work" ASPIRE_HOME="$work/aspire" DOTNET_GENERATE_ASPNET_CERTIFICATE=false
export NUGET_PACKAGES="$work/packages" NUGET_HTTP_CACHE_PATH="$work/http" npm_config_cache="$work/npm"
export MSBUILDDISABLENODEREUSE=1
export TMP="$work" TEMP="$work" TMPDIR="$work"
mkdir "$work/ts" "$work/cs"
cp tests/aspire-exports/{apphost.mts,probe.mjs} "$work/ts/"
cp tests/aspire-exports/probe.mjs samples/Aspire/AppHost/AppHost.csproj "$work/cs/"
cp samples/Aspire/NuGet.Config "$work/cs/"
dotnet pack src/ServiceBusLite.Aspire.Hosting -c Release -warnaserror --disable-build-servers \
    --artifacts-path "$work/build" -o "$work/cs/obj/feed"

aspire() { dotnet tool exec --yes Aspire.Cli@17.0.2 -- "$@"; }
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
    "local": { "source": "$work/cs/obj/feed" }
  }
}
JSON
    npm install --ignore-scripts --no-audit --no-fund typescript@5.9.3 @types/node@24 vscode-jsonrpc@8.2.1
    aspire integration search ServiceBusLite --non-interactive | grep -F ServiceBusLite.Aspire.Hosting
    aspire add ServiceBusLite.Aspire.Hosting --version 0.1.0-preview.1 --non-interactive
    aspire restore --non-interactive
    node node_modules/typescript/bin/tsc --strict --skipLibCheck --noEmit --module nodenext --target es2022 apphost.mts
)

(
    cd "$work/cs"
    cat > Program.cs <<'CS'
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
var builder = DistributedApplication.CreateBuilder(new DistributedApplicationOptions { DisableDashboard = true });
var bus = builder.AddServiceBusLite("messaging").WithImageTag(args[0]);
builder.AddExecutable("probe", "node", ".", "probe.mjs").WithReference(bus).WaitFor(bus);
await using var app = builder.Build();
await app.StartAsync(timeout.Token);
var result = await app.ResourceNotifications.WaitForResourceAsync("probe", e => e.Snapshot.ExitCode != null, timeout.Token);
await app.StopAsync(timeout.Token);
return result.Snapshot.ExitCode ?? 1;
CS
    dotnet build -c Release -warnaserror --disable-build-servers --artifacts-path "$work/consumer" \
        -p:RestorePackagesPath="$work/cs/obj/packages"
    ASPIRE_LAYOUT_PATH="$work/runtime" aspire setup --install-path "$work/runtime"
    export ASPIRE_DCP_PATH="$work/runtime/bundle/dcp" ASPIRE_DASHBOARD_PATH="$work/runtime/bundle/dashboard"
    dotnet "$work/consumer/bin/AppHost/release/AppHost.dll" "${SERVICEBUSLITE_TEST_IMAGE_TAG:-local}"
)
echo 'Aspire exports and Node connection properties: OK'
