#!/usr/bin/env bash
set -Eeuo pipefail

work=$(mktemp -d)
tag="integration-$$-$RANDOM"
cleanup() {
  docker image rm "servicebus-lite:$tag" >/dev/null 2>&1 || true
  # Windows can briefly hold the test host's working directory after it exits.
  for delay in 1 2 4; do
    if rm -rf "$work" 2>/dev/null; then return; fi
    sleep "$delay"
  done
  rm -rf "$work"
}
trap cleanup EXIT

if command -v cygpath >/dev/null; then
  work=$(cygpath -m "$work")
fi
cp samples/Aspire/NuGet.Config "$work/NuGet.Config"
dotnet pack src/ServiceBusLite.Aspire.Hosting -c Release -warnaserror \
  --artifacts-path "$work/build" -o "$work/obj/feed"
dotnet pack src/ServiceBusLite -c Release -warnaserror \
  --artifacts-path "$work/tool-build" -o "$work/tools"
package=("$work/obj/feed"/ServiceBusLite.Aspire.Hosting.*.nupkg)
version=${package[0]##*/ServiceBusLite.Aspire.Hosting.}
version=${version%.nupkg}
dotnet tool exec --yes Aspire.Cli@17.0.2 -- setup --install-path "$work/aspire"
docker build -q -t "servicebus-lite:$tag" .

export ASPIRE_DCP_PATH="$work/aspire/bundle/dcp"
export ASPIRE_DASHBOARD_PATH="$work/aspire/bundle/dashboard"
export SERVICEBUSLITE_TEST_IMAGE_TAG="$tag"
export SERVICEBUSLITE_TEST_TOOL_FEED="$work/tools"
dotnet test tests/ServiceBusLite.Aspire.Hosting.Tests -c Release -warnaserror --disable-build-servers \
  --artifacts-path "$work/test" --results-directory "$work/results" --logger "trx;LogFileName=aspire.trx" \
  -p:HostingPackageVersion="$version" -p:RestoreConfigFile="$work/NuGet.Config" \
  -p:RestorePackagesPath="$work/packages" -- RunConfiguration.TreatNoTestsAsError=true
grep -q 'testName=".*WaitFor_reports_failed_startup_and_releases_healthy_sdk_consumers".*outcome="Passed"' "$work/results/aspire.trx"
grep -q 'testName=".*AppHosts_isolate_ports_and_storage_and_restart_the_packed_tool".*outcome="Passed"' "$work/results/aspire.trx"
grep -q 'testName=".*Concurrent_apphosts_isolate_brokers_and_route_project_and_container_clients".*outcome="Passed"' "$work/results/aspire.trx"
echo 'Aspire smoke: OK'
