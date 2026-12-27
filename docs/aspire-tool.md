# Run ServiceBus Lite from Aspire without Docker

Use `AddServiceBusLiteTool` in a .NET 11 AppHost (`Aspire.Hosting.AppHost` and
`Aspire.Hosting.Dotnet` 17.0.2, with `ServiceBusLite.Aspire.Hosting`) to run
the packaged headless `.NET` tool on the host without Docker. The tool is packed
from `src/ServiceBusLite.Tool` and runs the same broker host as the native
container, without Explorer assets or a browser API.

Register the tool; it resolves `ServiceBusLite@0.2.0` from configured NuGet
feeds (NuGet.org by default):

```csharp
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddServiceBusLiteTool("messaging");
builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
builder.Build().Run();
```

To run a local build from this repository instead, pack the tool from the
repository root (or copy `ServiceBusLite.0.2.0.nupkg` into a trusted local folder)
and pass the feed path — an absolute path or one relative to the AppHost directory:

```sh
dotnet pack src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj -c Release -o "./local feed"
```

```csharp
var bus = builder.AddServiceBusLiteTool("messaging", "../local feed");
```

Use only a trusted feed containing `ServiceBusLite.0.2.0.nupkg` (the
tool runs under your user account), and guard local registrations with
`builder.ExecutionContext.IsRunMode` in deployable AppHosts. See
[SECURITY.md](../SECURITY.md).

## Behaviour and limits

- **Host processes only**: Container consumers fail at startup because gateway
  aliases fail the loopback HTTP authority check. Use `AddServiceBusLite` for
  containerised clients and keep `SERVICEBUSLITE_CONTAINER_BIND` disabled.
- **Endpoints and extensions**: Injects the same connection strings and
  `/health` check as the
  [container resource](../src/ServiceBusLite.Aspire.Hosting/README.md). Omit
  `packageSource` (`builder.AddServiceBusLiteTool("messaging")`) to resolve
  `ServiceBusLite@0.2.0` from configured NuGet feeds (NuGet.org by default), or
  pass a trusted local folder path. Tool resources support `AddQueue`, `AddTopic`,
  `WithConfigFile`, `WithDataPath`, `WithDiagnostics`, `WithOperationLogs`, and
  `WithManagementUi(enabled: true, explorerHostProjectOrExecutable: ...)`.
- **Instance-scoped management and companion Explorer**: `WithManagementUi`
  assigns a fresh per-registration `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`
  (`sbl-<random-id>`) so multiple tool brokers and AppHosts can run concurrently
  under one OS user without colliding on the default pipe. Passing a
  `ServiceBusLite.Explorer.Host` `.csproj`, `.dll` (for example from the portable
  Explorer ZIP), or executable path registers a `<name>-explorer` child resource
  on a dynamic loopback port with matching
  `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`, pinned
  `SERVICEBUSLITE_EXPLORER_ORIGIN`, `/health` readiness, and **Explorer**
  dashboard links. The companion waits up to 30 seconds for its own authenticated
  management channel; broker messaging health does not wait for Explorer. If the
  wait fails, verify management is enabled and versions are compatible, then
  restart the companion. Omitting the path enables the instance-scoped pipe on
  the tool broker for an external Explorer started with that same instance ID.
  The ID is stable across broker restarts within an AppHost run, but changes
  when the AppHost is recreated.
  On macOS and Linux, start an external Explorer with the same `TMPDIR` as
  the AppHost. .NET uses this directory for the management socket. If the
  socket path is too long, set `TMPDIR` to a shorter private directory
  before starting both processes.
- **Temporary storage**: Each registration uses an isolated temporary working
  directory and SQLite database. Restarting within the same AppHost retains
  messages; stopping and disposing the AppHost deletes the directory.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| Package not found | Re-run `dotnet pack` and verify the feed path relative to the AppHost directory. |
| `A compatible .NET SDK was not found` | Put a released .NET 11 SDK (`11.0.100+` with `dotnet tool exec`) on `PATH` (`dotnet --list-sdks`), or use a [manual tool-path install](dotnet-tool.md). |
| Occupied port | Remove fixed endpoint overrides and restart so Aspire assigns free loopback ports. |
| Dependent stuck in `Waiting` after broker exit | In Aspire 17.0.2, `WaitFor(..., WaitBehavior.StopOnResourceUnavailable)` can stay `Waiting` if the broker exits immediately after reaching `Running`. Fix the error in `messaging` logs and restart or cancel. |
