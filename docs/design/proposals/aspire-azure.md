# Using ServiceBus Lite with `AddAzureServiceBus`

> **Implemented source module:** `RunAsServiceBusLite()` is now implemented in [`src/ServiceBusLite.Aspire.Hosting.Azure`](../../../src/ServiceBusLite.Aspire.Hosting.Azure/README.md) as an optional project so `ServiceBusLite.Aspire.Hosting` avoids depending on `Aspire.Hosting.Azure.ServiceBus`. [Aspire's `RunAsEmulator()`](https://github.com/microsoft/aspire/blob/v17.0.2/src/Aspire.Hosting.Azure.ServiceBus/AzureServiceBusExtensions.cs#L398-L495) requires SQL Server even with a custom image.

## Run-mode workaround (Aspire 17.0.2)

Requires .NET 11, `Aspire.Hosting.Azure.ServiceBus` 17.0.2, and a [locally built `servicebus-lite:local` image](../../docker.md):

```csharp
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Azure;

var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddAzureServiceBus("bus");
if (builder.ExecutionContext.IsRunMode)
{
    bus.WithAnnotation(new EmulatorResourceAnnotation());
    builder.CreateResourceBuilder(new AzureServiceBusEmulatorResource(bus.Resource))
        .WithImage("servicebus-lite", "local")
        .WithEnvironment("SERVICEBUSLITE_CONTAINER_BIND", "true")
        .WithEndpoint(name: "emulator", targetPort: 5672)
        .WithHttpEndpoint(name: "admin", targetPort: 5300)
        .WithEndpoint("admin", e => e.ExcludeReferenceEndpoint = true)
        .WithHttpHealthCheck(path: "/health", endpointName: "admin");
}
bus.AddServiceBusQueue("orders");
builder.AddDotnetProject("worker", "../Consumer/Consumer.csproj").WithReference(bus);
builder.Build().Run();
```

`AzureServiceBusResource` detects `EmulatorResourceAnnotation` and expects the AMQP endpoint named `emulator`; HTTP administration uses a separate `admin` endpoint ([SDK compatibility](../../compatibility.md)).

## Key findings

- **Topology export:** A deferred `WithContainerFiles` callback can walk `builder.Resources` by `Parent` to emit `Config.json`, but Aspire's public rule model exposes correlation filters only—not SQL filters, SQL actions, or infrastructure customisations.
- **Reference and publish parity:** `WithReference` emits `UseDevelopmentEmulator=true` and child `EntityPath` values in run mode, while manifest/Bicep publish output stays byte-identical to an Azure-only AppHost (`disableLocalAuth: true`, no emulator container).
- **Fallback:** Branch before `AddAzureServiceBus`—use `AddConnectionString("bus", …)` for the [local tool](../../dotnet-tool.md) in run mode and declare Azure resources only in publish mode.
- **Before shipping:** Test live project/container clients, loopback isolation, multi-namespace declarations, rule routing, and publish parity on each Aspire upgrade.
