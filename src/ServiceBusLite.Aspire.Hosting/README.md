# ServiceBus Lite for Aspire

Use a .NET 11 AppHost with `Microsoft.NET.Sdk`, `Aspire.Hosting.AppHost` and
`Aspire.Hosting.Dotnet` 17.0.2. Reference `ServiceBusLite.Aspire.Hosting` in the
AppHost only. This preview uses a local project reference and container image.
Build the image from the repository root and substitute your AppHost path:

```sh
docker build -t servicebus-lite:local .
dotnet reference add src/ServiceBusLite.Aspire.Hosting/ServiceBusLite.Aspire.Hosting.csproj --project /path/to/AppHost.csproj
```

```csharp
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddServiceBusLite("messaging");
builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
builder.Build().Run();
```

`AddServiceBusLite` registers a local container and rejects publishing. In a
deployable AppHost, guard the local registration and references with
`builder.ExecutionContext.IsRunMode`. The image must already exist locally;
use `.WithImage("my-local-image", "my-tag")` to override it. Traffic is plaintext
and credentials are unchecked. Keep the listeners local and use synthetic data.

`ServiceBusLiteResource` exposes `AmqpEndpoint` (5672) and `HttpEndpoint` (5300).
Aspire assigns host ports and resolves both addresses for each consumer's network.
`WaitFor(bus)` waits for HTTP 200 from `/health`, which indicates AMQP readiness.
The option shown above fails the worker's startup if the broker exits; the default
allows the broker to restart while the worker waits.

With default reference injection, the worker can use `Azure.Messaging.ServiceBus`:

```csharp
await using var client = new ServiceBusClient(configuration.GetConnectionString("messaging")!);
var admin = new ServiceBusAdministrationClient(configuration["MESSAGING_ADMIN_CONNECTION_STRING"]!);
```

`ConnectionStrings__messaging` and `MESSAGING_CONNECTION_STRING` contain the
messaging connection string. `MESSAGING_ADMIN_CONNECTION_STRING` targets HTTP.
Both use `UseDevelopmentEmulator=true`. For explicit configuration mappings,
use `bus.Resource.ConnectionStringExpression` or
`bus.Resource.AdministrationConnectionStringExpression`. Give each broker a
distinct resource name to get separate configuration keys.
