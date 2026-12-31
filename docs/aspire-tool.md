# Aspire tool hosting (Docker-free)

Use `AddServiceBusLiteTool` in a .NET 11 Aspire 17.0.2 AppHost to run the headless `ServiceBusLite` .NET tool directly on the host without Docker. By default it resolves `ServiceBusLite@0.3.0` from configured NuGet feeds (NuGet.org):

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

To use a local build from source instead, pack the tool into a trusted folder and pass the feed path (absolute or relative to the AppHost directory):

**Bash**

```bash
dotnet pack src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj -c Release -o "./local feed"
```

**PowerShell**

```pwsh
dotnet pack src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj -c Release -o ".\local feed"
```

```csharp
var bus = builder.AddServiceBusLiteTool("messaging", "../local feed");
```

Guard local registrations with `builder.ExecutionContext.IsRunMode` in deployable AppHosts.

## Behaviour and limits

- **Host processes only:** Containerised consumers fail startup (use `AddServiceBusLite` for container clients).
- **Extensions:** Injects the same connection strings and `/health` check as `AddServiceBusLite` and supports `AddQueue`, `AddTopic`, `WithConfigFile`, `WithDataPath`, `WithDiagnostics`, `WithOperationLogs`, and `WithManagementUi`.
- **Companion Explorer & management instance:** `WithManagementUi(true, explorerHostProjectOrExecutable)` assigns a fresh `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` (`sbl-<id>`) per registration and starts a `<name>-explorer` child resource on a dynamic loopback port with pinned origin, `/health`, and an **Explorer** dashboard link (waits up to 30 s for the pipe without delaying messaging readiness). Omit the path to enable the instance-scoped pipe for an external Explorer. On macOS/Linux, start external Explorers with the same `TMPDIR` as the AppHost (shorten `TMPDIR` if the socket path exceeds OS limits).
- **Storage:** Defaults to an isolated temporary working directory and SQLite database (survives restarts within the same AppHost; deleted on AppHost disposal).

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| Package not found | Re-run `dotnet pack` and check the feed path relative to the AppHost directory. |
| `A compatible .NET SDK was not found` | Put a .NET 11 SDK (`11.0.100+` with `dotnet tool exec`) on `PATH`, or install via [.NET tool](dotnet-tool.md). |
| Occupied port | Remove fixed endpoint overrides so Aspire assigns free loopback ports. |
| Dependent stuck in `Waiting` after broker exit | In Aspire 17.0.2, `WaitFor(..., WaitBehavior.StopOnResourceUnavailable)` can stay `Waiting` if the broker exits immediately after `Running`. Check `messaging` logs and restart. |
