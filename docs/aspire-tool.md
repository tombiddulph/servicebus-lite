# Run ServiceBus Lite from Aspire without Docker

Use `AddServiceBusLiteTool` in a .NET 11 AppHost (`Aspire.Hosting.AppHost` and
`Aspire.Hosting.Dotnet` 17.0.2, with `ServiceBusLite.Aspire.Hosting`) to run
the packaged headless `.NET` tool on the host without Docker. The tool is packed
from `src/ServiceBusLite.Tool` and runs the same broker host as the native
container, without Explorer assets or a browser API.

Pack the tool from the repository root (or copy
`ServiceBusLite.0.1.0-preview.2.nupkg` into a trusted local folder):

```sh
dotnet pack src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj -c Release -o "./local feed"
```

Register the tool with an absolute feed path or one relative to the AppHost
directory:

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

Use only a trusted feed containing `ServiceBusLite.0.1.0-preview.2.nupkg` (the
tool runs under your user account), and guard local registrations with
`builder.ExecutionContext.IsRunMode` in deployable AppHosts. See
[SECURITY.md](../SECURITY.md).

## Behaviour and limits

- **Host processes only**: Container consumers fail at startup because gateway
  aliases fail the loopback HTTP authority check. Use `AddServiceBusLite` for
  containerised clients and keep `SERVICEBUSLITE_CONTAINER_BIND` disabled.
- **Endpoints and extensions**: Injects the same connection strings and
  `/health` check as the
  [container resource](../src/ServiceBusLite.Aspire.Hosting/README.md).
  Container extensions (`WithDataVolume`, `WithManagementUi`, `WithConfigFile`)
  do not apply. The tool launcher does not enable
  `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED`, so it exposes no Explorer UI or
  `/$explorer/api/v1`; the broker's administration listener serves `/health`
  and SDK Atom administration only. If you need the private channel for a
  separately managed Explorer, configure it on a host-process broker yourself
  and keep both processes on the same OS user and namespace (see
  [Aspire hosting](aspire.md)).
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
