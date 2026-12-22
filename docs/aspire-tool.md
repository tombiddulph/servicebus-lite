# Run ServiceBus Lite from Aspire without Docker

Use a .NET 11 AppHost with `Aspire.Hosting.AppHost` 17.0.2 and a reference to
`ServiceBusLite.Aspire.Hosting`. Pack the tool from the repository root, or
copy the same `.nupkg` into a trusted local directory on the AppHost machine.

```sh
dotnet pack src/ServiceBusLite -c Release -o "./local feed"
```

```csharp
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddServiceBusLiteTool("messaging", "../local feed");
builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
builder.Build().Run();
```

`AddDotnetProject` requires `Aspire.Hosting.Dotnet` 17.0.2. The feed path is
absolute or relative to the AppHost directory. The example assumes the AppHost
is one directory below the repository root. The folder must contain
`ServiceBusLite.0.1.0-preview.1.nupkg`. Only use packages you trust: this runs
their code under your user account. Guard local registrations and references
with `builder.ExecutionContext.IsRunMode` in deployable AppHosts.

## Networking and lifetime

`ServiceBusLiteToolResource` is an Aspire executable. Aspire assigns both
loopback ports before launch. The HTTP listener checks its own port against
the request's `Host` header, so the endpoints are proxyless. `WaitFor` waits
for HTTP 200 from `/health` (AMQP ready). As with the
[container resource](../src/ServiceBusLite.Aspire.Hosting/README.md),
host clients receive `ConnectionStrings__messaging`, `MESSAGING_CONNECTION_STRING`
and `MESSAGING_ADMIN_CONNECTION_STRING`. Use `ServiceBusClient` with a messaging
string and `ServiceBusAdministrationClient` with the administration string.
Traffic is plaintext and credentials are unchecked. Use synthetic data.

Only host processes are supported. Container references fail at startup:
Aspire's container tunnel and host gateway aliases don't satisfy the loopback
HTTP authority check. Use `AddServiceBusLite` with the container image for
container clients. Keep `SERVICEBUSLITE_CONTAINER_BIND` disabled.

Each registration gets its own temporary working directory, .NET CLI home,
NuGet package cache and SQLite database. Restarting the resource in the same
AppHost retains messages. Stopping and disposing the AppHost deletes this
directory. Use `Run()` or pair `StartAsync` with `StopAsync` before disposal.
The launcher defaults `DcpPublisher:WaitForResourceCleanup` to `true` for this
AppHost so Aspire waits for processes to release files before deletion. An
explicit `false` or a forced kill can leave temporary files behind.

## Launcher and troubleshooting

Aspire 17's [tool resource](https://aspire.dev/integrations/dotnet/dotnet-tool-resources/)
requires experimental APIs and documents concurrent execution and offline
cache limitations. This integration uses `ExecutableResource` and
`dotnet tool exec --yes --source <folder> ServiceBusLite@0.1.0-preview.1`
with a private cache. DCP manages the process tree. No global tool or
diagnostic suppression is required.

If the package is missing, rerun the pack command and check the feed path.
If startup fails, check the `messaging` resource logs. Put `dotnet` on the
AppHost's `PATH` and run `dotnet --list-sdks` there. The launcher's private
`global.json` requests `11.0.100` with `latestFeature` roll-forward and
excludes previews. With no compatible SDK, the log reports
`A compatible .NET SDK was not found` and the requested version. Install a
released .NET 11 SDK with `dotnet tool exec` support. If `exec` is unavailable,
use the [private tool-path install](dotnet-tool.md) and run the command
separately on two unused loopback ports. That manual fallback has no Aspire lifecycle.
For an occupied port, remove fixed endpoint overrides and restart the AppHost.

In Aspire 17.0.2, `WaitForResourceHealthyAsync` with
`WaitBehavior.StopOnResourceUnavailable` throws `DistributedApplicationException`
when the launcher exits before health passes. A dependent using `WaitFor`
with the same behavior can still stay in `Waiting` if it saw the launcher
reach `Running` first. The consumer never starts in that state, and
`app.StartAsync()` itself can remain pending. Fix the cause and restart the
resource, or cancel the AppHost. In tests, pass a deadline token to
`StartAsync` as well as to health waits, and call `StopAsync` with a fresh
token during cleanup.

## Docker-free verification

From the repository root in Bash, with the Aspire 17.0.2 bundle installed
as described in the [hosting tests](../tests/ServiceBusLite.Aspire.Hosting.Tests/README.md):

```sh
ASPIRE_DCP_PATH="$bundle_root/bundle/dcp" \
ASPIRE_DASHBOARD_PATH="$bundle_root/bundle/dashboard" \
SERVICEBUSLITE_TEST_TOOL_FEED="$PWD/local feed" \
dotnet test tests/ServiceBusLite.Aspire.Hosting.Tests -c Release -warnaserror \
  --filter FullyQualifiedName~ServiceBusLiteToolResourceTests
```

The missing-SDK test limits `sdk.paths` to the tool's temporary directory
before starting it. It checks the SDK diagnostic and dependent startup
without changing any installed SDK or the AppHost's SDK selection.
