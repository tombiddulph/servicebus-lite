#!/usr/bin/env bash
set -euo pipefail

if (($# == 2)); then
    feed=$(cd "$1" && pwd)
    version=$2
elif (($# != 0)); then
    echo "Usage: $0 [feed version]" >&2
    exit 2
fi

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-testcontainers.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$root"

if (($# == 0)); then
    feed="$work/feed"
    base_version=$(dotnet msbuild src/ServiceBusLite.Testcontainers/ServiceBusLite.Testcontainers.csproj -getProperty:PackageVersion)
    version="${base_version}-test.${RANDOM}${RANDOM}"
    dotnet restore src/ServiceBusLite.Testcontainers \
        --source https://api.nuget.org/v3/index.json \
        --artifacts-path "$work/build" \
        --disable-build-servers
    dotnet pack src/ServiceBusLite.Testcontainers \
        --no-restore \
        -c Release \
        -warnaserror \
        --artifacts-path "$work/build" \
        --disable-build-servers \
        -o "$feed" \
        -p:PackageVersion="$version"
fi

package="$feed/ServiceBusLite.Testcontainers.$version.nupkg"
unzip -Z1 "$package" > "$work/package-contents"
for entry in \
    lib/net10.0/ServiceBusLite.Testcontainers.dll \
    lib/net10.0/ServiceBusLite.Testcontainers.xml \
    lib/net11.0/ServiceBusLite.Testcontainers.dll \
    lib/net11.0/ServiceBusLite.Testcontainers.xml \
    README.md \
    LICENSE \
    THIRD-PARTY-NOTICES.md; do
    grep -Fxq "$entry" "$work/package-contents"
done

mkdir -p "$work/consumer"
cat > "$work/consumer/NuGet.Config" <<XML
<configuration>
  <config>
    <add key="globalPackagesFolder" value="$work/packages" />
  </config>
  <packageSources>
    <clear />
    <add key="local" value="$feed" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
  <packageSourceMapping>
    <clear />
    <packageSource key="local">
      <package pattern="ServiceBusLite.Testcontainers" />
    </packageSource>
    <packageSource key="nuget.org">
      <package pattern="*" />
    </packageSource>
  </packageSourceMapping>
</configuration>
XML

cat > "$work/consumer/consumer.csproj" <<PROJECT
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFrameworks>net10.0;net11.0</TargetFrameworks>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
    <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="ServiceBusLite.Testcontainers" Version="[$version]" />
    <PackageReference Include="Azure.Messaging.ServiceBus" Version="7.21.0" />
  </ItemGroup>
</Project>
PROJECT

cat > "$work/consumer/Program.cs" <<'CS'
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Testcontainers;

var image = Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_IMAGE");
var builder = string.IsNullOrWhiteSpace(image)
    ? new ServiceBusLiteBuilder().WithLocalImage()
    : new ServiceBusLiteBuilder(image);
await using var container = builder.Build();
await container.StartAsync();

var admin = new ServiceBusAdministrationClient(container.GetAdministrationConnectionString());
if (!(await admin.QueueExistsAsync("orders")).Value)
{
    throw new InvalidOperationException("orders queue missing");
}

await using var client = new ServiceBusClient(container.GetConnectionString());
await using var sender = client.CreateSender("orders");
await sender.SendMessageAsync(new ServiceBusMessage("packed"));
await using var receiver = client.CreateReceiver("orders");
var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
if (message?.Body.ToString() != "packed")
{
    throw new InvalidOperationException("Message not received");
}

await receiver.CompleteMessageAsync(message);
CS

export NUGET_PACKAGES="$work/packages"
dotnet restore "$work/consumer/consumer.csproj" --configfile "$work/consumer/NuGet.Config" --disable-build-servers
lower_version=$(printf '%s' "$version" | tr '[:upper:]' '[:lower:]')
cmp "$package" \
    "$NUGET_PACKAGES/servicebuslite.testcontainers/$lower_version/servicebuslite.testcontainers.$lower_version.nupkg"
dotnet build "$work/consumer/consumer.csproj" -c Release -f net10.0 -warnaserror --no-restore --disable-build-servers
dotnet run --project "$work/consumer/consumer.csproj" -c Release -f net11.0 -warnaserror --no-restore --disable-build-servers
echo "Packed Testcontainers consumer passed."
