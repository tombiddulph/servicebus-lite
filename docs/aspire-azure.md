# Using ServiceBus Lite with `AddAzureServiceBus` (private issue `#97`)

**Decision:** A run-only `RunAsServiceBusLite()` adapter is feasible with public
Aspire 17.0.2 APIs. Keep it optional: only the adapter should depend on
`Aspire.Hosting.Azure.ServiceBus`. The extension was prototyped and is not shipped.
[Aspire's `RunAsEmulator()`](https://github.com/microsoft/aspire/blob/v17.0.2/src/Aspire.Hosting.Azure.ServiceBus/AzureServiceBusExtensions.cs#L398-L495)
adds or requires SQL Server even with a different image.

## Tested AppHost example

Use .NET 11 with `Aspire.Hosting.AppHost`, `Aspire.Hosting.Dotnet` and
`Aspire.Hosting.Azure.ServiceBus` 17.0.2. [Build `servicebus-lite:local`](docker.md)
and adjust the consumer path. This example relies on the local default `orders`
queue. `AddServiceBusQueue` declares it for Azure; other local entities need configuration.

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

The [wrapper](https://github.com/microsoft/aspire/blob/v17.0.2/src/Aspire.Hosting.Azure.ServiceBus/AzureServiceBusEmulatorResource.cs)
shares the namespace's annotations. The [namespace](https://github.com/microsoft/aspire/blob/v17.0.2/src/Aspire.Hosting.Azure.ServiceBus/AzureServiceBusResource.cs#L47-L91)
detects the container and expects the exact endpoint name `emulator`. Keep host
ports on loopback. Messaging uses plaintext AMQP/TCP; HTTP administration needs
its own endpoint. See [SDK compatibility](compatibility.md).

## Offline evidence and limits

- **Run:** A larger probe used a deferred [`WithContainerFiles`](https://github.com/microsoft/aspire/blob/v17.0.2/src/Aspire.Hosting/api/Aspire.Hosting.cs)
  callback to walk `builder.Resources` by `Parent` after declarations. It emitted
  `Config.json` for one namespace, queue `orders` (`MaxDeliveryCount = 3`), topic
  `events`, subscription `west` and correlation rule `western` (`region = west`).
  Use physical names independently of Aspire resource names. The [public rule model](https://github.com/microsoft/aspire/blob/v17.0.2/src/Aspire.Hosting.Azure.ServiceBus/api/Aspire.Hosting.Azure.ServiceBus.cs)
  exposes correlation fields but no SQL expression or action. Infrastructure-only
  customizations cannot be inferred from these resources. Reject unsupported settings
  such as sessions, duplicate detection and forwarding locally.
- **References:** With simulated loopback ports, `WithReference` produced
  `ConnectionStrings__bus` with `UseDevelopmentEmulator=true` and child `EntityPath`
  values `orders`, `events` and `events/Subscriptions/west`. With these values and
  separately with a synthetic publish endpoint, `AddAzureServiceBusClient` 17.0.2
  resolved SDK 7.21.0 clients and constructed senders and a subscription receiver.
  No broker, container, message traffic, Azure login or deployment was exercised.
- **Publish:** Running the built AppHost DLL with `--publisher manifest --output-path out/manifest.json`
  produced a manifest and two Bicep modules byte-identical to the Azure-only baseline.
  They retained the topology, endpoint output, role assignment and `disableLocalAuth: true`;
  no development credentials, UI, SQL Server or emulator container appeared.
- **Explicit fallback tested:** Branch before `AddAzureServiceBus`. In run mode use
  `AddConnectionString("bus", …)` for the [local tool](dotnet-tool.md); in publish
  mode declare Azure and its children. `WithReference` preserves the namespace key,
  but local seeding, readiness and child references are then manual.

Before shipping, test project and container clients against a running image, health
and loopback isolation, late declarations across two namespaces, rule routing and
unsupported settings. Repeat the publish comparison on each Aspire upgrade.
