# ServiceBusLite.Testcontainers

Run an isolated, single-container Azure Service Bus emulator inside your `.NET 10` (LTS) or `.NET 11` integration tests using [Testcontainers for .NET](https://dotnet.testcontainers.org/). No SQL Server sidecar, no EULA acceptance, and no fixed entity quotas.

The package depends only on `Testcontainers` — it carries no dependency on xUnit or `Azure.Messaging.ServiceBus`, so it works with any test framework and SDK version.

> [!NOTE]
> For local development and testing only. Listeners bind without credential validation by default; use synthetic data on a trusted machine. See [SECURITY.md](../SECURITY.md). This independent project is not affiliated with or endorsed by Microsoft.

## Choosing a hosting package

| Package | Target | Best for |
| --- | --- | --- |
| `ServiceBusLite.Testcontainers` | `.NET 10` (LTS), `.NET 11` | Containerised integration tests in CI or locally, verifying the published Linux OCI image with any test framework. |
| [`ServiceBusLite.Testing`](testing.md) | `.NET 11` | Fast in-process tests without Docker, using virtual time, fault injection, snapshots, and flow tracing. |
| [`ServiceBusLite.Aspire.Hosting`](aspire.md) | `.NET 10`, `.NET 11` | Local multi-service development and end-to-end tests orchestrated by an Aspire AppHost. |

## Install

> [!NOTE]
> `ServiceBusLite.Testcontainers` is prepared for the next release and is not yet published on NuGet.org. Until it is published, pack `src/ServiceBusLite.Testcontainers` from source into a local NuGet feed (see [tests/testcontainers/README.md](../tests/testcontainers/README.md)) or reference the project directly.

Add `ServiceBusLite.Testcontainers` along with `Azure.Messaging.ServiceBus` (the module intentionally omits any client SDK dependency):

**Bash**

```bash
dotnet add package ServiceBusLite.Testcontainers --version 0.2.0
dotnet add package Azure.Messaging.ServiceBus --version 7.21.0
```

**PowerShell**

```pwsh
dotnet add package ServiceBusLite.Testcontainers --version 0.2.0
dotnet add package Azure.Messaging.ServiceBus --version 7.21.0
```

## Quick start

```csharp
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Testcontainers;

await using var container = new ServiceBusLiteBuilder().Build();
await container.StartAsync();

var admin = new ServiceBusAdministrationClient(container.GetAdministrationConnectionString());
await admin.CreateQueueAsync("invoices");

await using var client = new ServiceBusClient(container.GetConnectionString());
await using var sender = client.CreateSender("invoices");
await using var receiver = client.CreateReceiver("invoices");

await sender.SendMessageAsync(new ServiceBusMessage("hello"));
var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new TimeoutException();
await receiver.CompleteMessageAsync(message);
```

By default, `new ServiceBusLiteBuilder()` configures:

- Image: `ghcr.io/tombiddulph/servicebus-lite:0.2.0` (override via `new ServiceBusLiteBuilder(string image)` or `new ServiceBusLiteBuilder(IImage image)`)
- Environment: `SERVICEBUSLITE_CONTAINER_BIND=true`
- Dynamic host ports for AMQP (`5672/tcp`) and HTTP administration (`5300/tcp`), with [host addresses selected by the builder](#host-port-publication)
- Readiness wait strategy: `GET /health` returning HTTP `200` with `{"ready":true}`
- Standard Testcontainers `Hostname`-based connection strings and the default Resource Reaper (Ryuk)
- A default `orders` queue when no `Config.json` is supplied

Always keep the two connection strings separate: pass `GetConnectionString()` to `ServiceBusClient` and `GetAdministrationConnectionString()` to `ServiceBusAdministrationClient`. Both include `UseDevelopmentEmulator=true;`.

## Host port publication

`SERVICEBUSLITE_CONTAINER_BIND=true` lets the broker listen inside the container. Docker publishes each port on the **daemon's host**. The builder uses the first matching row for each binding:

| Condition | Host address requested for AMQP and administration |
| --- | --- |
| Caller already set a non-empty `HostIP` | Preserve that address. |
| Test process sees `/.dockerenv` (containerised runner) | Leave unset for Docker, even with a loopback override. |
| Non-blank `TestcontainersSettings.DockerHostOverride` or, failing that, `TESTCONTAINERS_HOST_OVERRIDE` | Use `127.0.0.1` for `localhost` or IPv4 loopback, `::1` for IPv6 loopback. Otherwise leave unset, regardless of endpoint. |
| Local Unix socket, Windows named pipe or no endpoint | `127.0.0.1` |
| Loopback Docker endpoint | `127.0.0.1` for `localhost` or IPv4 loopback; `::1` for IPv6 loopback. |
| Other endpoint, including a remote daemon | Leave unset for Docker. |

Docker may publish an unset address on **all interfaces**. A host override selects how the test reaches Docker's published ports; a non-loopback override does not pin the binding to that address. Runners without `/.dockerenv` follow the remaining rows. Loopback on a separate daemon host may be unreachable from the test process.

Follow the [local safety limits](../SECURITY.md#local-safety-limits): use a trusted, disposable local fixture with synthetic data and dummy credentials. Check isolation **before** starting. Use a runner only if its daemon keeps both ports local and the runner can reach them. Shared or externally reachable daemons and forwarding ports to other machines are unsupported.

To verify publication, pause after `StartAsync()` in the quick start and use `container.Id` with the same Docker daemon:

```bash
docker inspect --format '{{json .NetworkSettings.Ports}}' "$CONTAINER_ID"
```

Check every `HostIp` for `5672/tcp` and `5300/tcp` (normally only `127.0.0.1`). Compare their `HostPort` values with `GetAmqpPort()` and `GetAdministrationPort()` respectively. `HostConfig.PortBindings` shows the request. See the [opt-in fixture](../tests/testcontainers/README.md#verify-published-ports) for automated checks.

The `/health` probe sends `Host: localhost`. Readiness and AMQP success alone cannot verify publication or HTTP administration access. Host-side `ServiceBusAdministrationClient` calls on mapped ports require a loopback `Hostname` (`localhost` or `127.0.0.1`). For container-to-container administration on a shared Docker network, use `.WithNetwork(...)` and `.WithNetworkAliases(...)` and set `SERVICEBUSLITE_ADMIN_ALIAS` to the broker's network alias.

## Test framework examples

### xUnit (v2)

Share one container across a test class with `IAsyncLifetime` (note: xUnit v3 uses `ValueTask` signatures for `IAsyncLifetime`), or across multiple classes with `ICollectionFixture<T>`:

```csharp
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Testcontainers;
using Xunit;

public sealed class ServiceBusFixture : IAsyncLifetime
{
    public ServiceBusLiteContainer Container { get; } = new ServiceBusLiteBuilder().Build();

    public string ConnectionString => Container.GetConnectionString();
    public string AdministrationConnectionString => Container.GetAdministrationConnectionString();

    public async Task InitializeAsync()
    {
        await Container.StartAsync();
        var admin = new ServiceBusAdministrationClient(AdministrationConnectionString);
        await admin.CreateQueueAsync("invoices");
    }

    public Task DisposeAsync() => Container.DisposeAsync().AsTask();
}

[CollectionDefinition(Name)]
public sealed class ServiceBusCollection : ICollectionFixture<ServiceBusFixture>
{
    public const string Name = "servicebus-lite";
}

[Collection(ServiceBusCollection.Name)]
public sealed class InvoicesTests(ServiceBusFixture fixture)
{
    [Fact]
    public async Task Sends_and_receives()
    {
        await using var client = new ServiceBusClient(fixture.ConnectionString);
        await using var sender = client.CreateSender("invoices");
        await using var receiver = client.CreateReceiver("invoices");

        await sender.SendMessageAsync(new ServiceBusMessage("hello"));
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        await receiver.CompleteMessageAsync(message);
    }
}
```

### NUnit

Start and dispose the container once per fixture with `[OneTimeSetUp]` and `[OneTimeTearDown]`:

```csharp
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using NUnit.Framework;
using ServiceBusLite.Testcontainers;

[TestFixture]
public sealed class InvoicesTests
{
    private ServiceBusLiteContainer _container = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        _container = new ServiceBusLiteBuilder().Build();
        await _container.StartAsync();
        var admin = new ServiceBusAdministrationClient(_container.GetAdministrationConnectionString());
        await admin.CreateQueueAsync("invoices");
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown() => await _container.DisposeAsync();

    [Test]
    public async Task Sends_and_receives()
    {
        await using var client = new ServiceBusClient(_container.GetConnectionString());
        await using var sender = client.CreateSender("invoices");
        await using var receiver = client.CreateReceiver("invoices");

        await sender.SendMessageAsync(new ServiceBusMessage("hello"));
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.That(message, Is.Not.Null);
        await receiver.CompleteMessageAsync(message!);
    }
}
```

### MSTest

Use `[ClassInitialize]` and `[ClassCleanup]` for a test class (or `[AssemblyInitialize]` and `[AssemblyCleanup]` to share one broker across an assembly):

```csharp
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using ServiceBusLite.Testcontainers;

[TestClass]
public sealed class InvoicesTests
{
    private static ServiceBusLiteContainer _container = null!;

    [ClassInitialize]
    public static async Task ClassInitialize(TestContext _)
    {
        _container = new ServiceBusLiteBuilder().Build();
        await _container.StartAsync();
        var admin = new ServiceBusAdministrationClient(_container.GetAdministrationConnectionString());
        await admin.CreateQueueAsync("invoices");
    }

    [ClassCleanup]
    public static async Task ClassCleanup() => await _container.DisposeAsync();

    [TestMethod]
    public async Task Sends_and_receives()
    {
        await using var client = new ServiceBusClient(_container.GetConnectionString());
        await using var sender = client.CreateSender("invoices");
        await using var receiver = client.CreateReceiver("invoices");

        await sender.SendMessageAsync(new ServiceBusMessage("hello"));
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.IsNotNull(message);
        await receiver.CompleteMessageAsync(message);
    }
}
```

## Seeding topology with `Config.json`

Use `.WithConfigFile(string filePath)` to copy a `Config.json` snapshot from disk into the container, or `.WithConfigJson(string configJson)` to supply inline JSON without managing a temporary file. Both copy the configuration bytes to `/app/Config.json` via `WithResourceMapping` (read-only mode `0444`) and set `SERVICEBUSLITE_CONFIG_PATH=/app/Config.json`. If you call either method more than once, the last call wins deterministically.

```csharp
// From a file on disk
await using var fromFile = new ServiceBusLiteBuilder()
    .WithConfigFile(Path.GetFullPath("Config.json"))
    .Build();

// Inline JSON
const string configJson = """
{
  "UserConfig": {
    "Namespaces": [{
      "Name": "sbemulatorns",
      "Queues": [{ "Name": "orders" }],
      "Topics": [{
        "Name": "events",
        "Subscriptions": [{
          "Name": "west",
          "Rules": [{
            "Name": "western",
            "Properties": {
              "FilterType": "Sql",
              "SqlFilter": { "SqlExpression": "region = 'west'" }
            }
          }]
        }]
      }]
    }]
  }
}
""";

await using var fromJson = new ServiceBusLiteBuilder()
    .WithConfigJson(configJson)
    .Build();
```

See [`Config.json` compatibility](migration.md#configjson-compatibility) for supported properties and read-only vs editable rules.

## SQLite persistence across restarts

Storage is in-memory by default. To persist entities, rules, messages, schedules, and dead letters across container restarts, create a Testcontainers-managed volume with `VolumeBuilder` and set `SERVICEBUSLITE_METADATA_PATH`:

```csharp
using DotNet.Testcontainers.Builders;

await using var volume = new VolumeBuilder().Build();
await volume.CreateAsync();

var builder = new ServiceBusLiteBuilder()
    .WithVolumeMount(volume, "/data")
    .WithEnvironment("SERVICEBUSLITE_METADATA_PATH", "/data/broker.db");

await using var container = builder.Build();
await container.StartAsync();
```

Using `VolumeBuilder` isolates each test run and removes the volume on disposal; passing a fixed string volume name persists outside the test lifecycle and can conflict across parallel runs. The container runs as the non-root `app` user (UID `1654`). Docker initialises empty volumes with that ownership; if you bind-mount a host directory instead, ensure it is writable by UID `1654`. Only one broker can open a SQLite file at a time (exclusive file lock).

## Using with MassTransit and Wolverine

Pass the two connection strings separately when wiring messaging frameworks:

- **MassTransit:** supply a `ServiceBusClient` (from `GetConnectionString()`) and `ServiceBusAdministrationClient` (from `GetAdministrationConnectionString()`) via `Host(Uri, client, admin)`. See [MassTransit](integrations/masstransit.md) for the required local overrides.
- **Wolverine:** configure Wolverine with the AMQP and HTTP administration endpoints from `GetConnectionString()` and `GetAdministrationConnectionString()`. See [Wolverine](integrations/wolverine.md) for verified scenarios and limits.

## Testing against a locally built image

To test against an image built from source instead of pulling from GHCR, chain `.WithLocalImage()` (defaults to `"local"`, resolving to `servicebus-lite:local` with `PullPolicy.Never`):

```csharp
await using var container = new ServiceBusLiteBuilder()
    .WithLocalImage() // or .WithLocalImage("my-tag")
    .Build();
```

See [Build from source](docker.md#build-from-source) for the `docker build` command.

## Migrating from Microsoft's `Testcontainers.ServiceBus`

`ServiceBusLite.Testcontainers` replaces the multi-container Microsoft emulator setup with a single headless broker while keeping standard AMQP and `Config.json` conventions:

| Concern | Microsoft `Testcontainers.ServiceBus` (`4.17.0`) | `ServiceBusLite.Testcontainers` |
| --- | --- | --- |
| Containers | Emulator plus SQL Server 2022 sidecar | Single headless container (`ghcr.io/tombiddulph/servicebus-lite:0.2.0`) |
| EULA | Requires `.WithAcceptLicenseAgreement(true)` | No EULA acceptance required |
| Topology seeding | `.WithConfig(filePath)` | `.WithConfigFile(filePath)` or `.WithConfigJson(json)` |
| Connection strings | `GetConnectionString()` (AMQP) and `GetHttpConnectionString()` (HTTP admin) | `GetConnectionString()` (AMQP) and `GetAdministrationConnectionString()` (HTTP admin) |
| Target frameworks | `.NET` via Testcontainers | `.NET 10` (LTS) and `.NET 11` |
| Entity quotas | Emulator quotas apply | No fixed caps on queues, topics, subscriptions, or rules |

See [Migration and troubleshooting](migration.md) for broader differences from Microsoft's emulator and SDK quirks.

## API summary

Namespace: `ServiceBusLite.Testcontainers`

- **`ServiceBusLiteConfiguration : ContainerConfiguration`** — configuration class backing the builder and container.
- **`ServiceBusLiteBuilder : ContainerBuilder<ServiceBusLiteBuilder, ServiceBusLiteContainer, ServiceBusLiteConfiguration>`**
  - Constants: `DefaultImageTag = "0.2.0"`, `DefaultImage = "ghcr.io/tombiddulph/servicebus-lite:0.2.0"`, `AmqpPort = 5672`, `AdministrationPort = 5300`, `ContainerConfigPath = "/app/Config.json"`
  - Constructors: `new ServiceBusLiteBuilder()`, `new ServiceBusLiteBuilder(string image)`, `new ServiceBusLiteBuilder(IImage image)`
  - Helpers: `.WithConfigFile(string filePath)`, `.WithConfigJson(string configJson)`, `.WithLocalImage(string tag = "local")`
  - Inherited: `.WithEnvironment(...)`, `.WithVolumeMount(...)`, `.WithNetwork(...)`, and all standard Testcontainers builder methods
- **`ServiceBusLiteContainer : DockerContainer`**
  - `GetConnectionString()` — AMQP connection string (`Endpoint=sb://{Hostname}:{AmqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;`)
  - `GetAdministrationConnectionString()` — HTTP administration connection string targeting `GetAdministrationPort()`
  - `GetAmqpPort()` (`ushort`) and `GetAdministrationPort()` (`ushort`)
