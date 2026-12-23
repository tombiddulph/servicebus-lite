using System.Net;
using System.Net.Sockets;
using System.Reflection;
using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Native.Administration;
using Xunit.Abstractions;

namespace ServiceBusLite.UI.Tests;

internal sealed record BrowserBroker(
    IPage Page,
    ServiceBusClient Client,
    string DataDirectory,
    int AmqpPort,
    Uri AdministrationEndpoint,
    string AdministrationConnectionString)
{
    public static async Task RunAsync(ITestOutputHelper output, bool sqlite, Func<BrowserBroker, Task> workflow)
    {
        var directory = Directory.CreateTempSubdirectory("sbl-ui-");
        try
        {
            var database = sqlite ? Path.Combine(directory.FullName, "broker.db") : null;
            using var store = new QueueMetadataStore(database);
            var config = await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json"));
            store.SeedQueues(ConfigJsonParser.Parse(config), output.WriteLine);

            // AMQP requires a positive port. Keep the reservation until the host is ready to bind.
            using var reservation = new TcpListener(IPAddress.Loopback, 0);
            reservation.Start();
            var port = ((IPEndPoint)reservation.LocalEndpoint).Port;
            using var host = new AmqpHost(port, store);
            reservation.Stop();
            host.Start();
            var reader = host.CreateManagementReader(configFile: true);
            await using var management = await StartManagementAsync(reader, store);
            await using var administration = await NativeAdministrationServer.StartAsync(store, isReady: () => host.IsReady,
                prometheusEnabled: false);
            await using var explorer = await StartExplorerAsync(management);
            output.WriteLine($"Storage: {(sqlite ? "SQLite" : "memory")}; AMQP: 127.0.0.1:{port}; " +
                $"HTTP: {administration.Endpoint}; Explorer: {explorer.Endpoint}");

            await using var client = new ServiceBusClient(Connection(port),
                new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) } });
            using var playwright = await Playwright.CreateAsync();
            await using var browser = await playwright.Chromium.LaunchAsync();
            await using var context = await browser.NewContextAsync(new() { BaseURL = explorer.Endpoint.AbsoluteUri });
            var page = await context.NewPageAsync();
            await workflow(new BrowserBroker(page, client, directory.FullName, port,
                administration.Endpoint, Connection(administration.Port)));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    internal static async Task RunWithReaderAsync(ITestOutputHelper output, IManagementReader reader,
        Func<IPage, Uri, Task> workflow)
    {
        await using var management = await StartManagementAsync(reader);
        await using var explorer = await StartExplorerAsync(management);
        output.WriteLine($"Reader fixture; Explorer: {explorer.Endpoint}");
        using var playwright = await Playwright.CreateAsync();
        await using var browser = await playwright.Chromium.LaunchAsync();
        await using var context = await browser.NewContextAsync(new() { BaseURL = explorer.Endpoint.AbsoluteUri });
        var page = await context.NewPageAsync();
        await workflow(page, explorer.Endpoint);
    }

    internal static Task<LocalManagementServer> StartManagementAsync(IManagementReader reader,
        QueueMetadataStore? store = null)
    {
        var options = new LocalManagementServerOptions
        {
            Enabled = true,
            Reader = reader,
            Sender = reader as IMessageSender,
            Redrive = reader as IRedrive,
            RoutingPreview = reader as IRoutingPreview,
            Receiver = reader as IManagementReceiver,
            Removal = reader as IMessageRemoval,
            MetricReader = reader as IMetricReader,
            ActivityReader = reader as IActivityReader,
            ActivityCapture = reader as IActivityCapture,
            EntityManager = reader as IEntityManager ?? NativeService<IEntityManager>(store, "EntityManager"),
            RuleManager = reader as IRuleManager ?? NativeService<IRuleManager>(store, "RuleManager"),
            ConfigurationPreview = reader as IConfigurationPreview ??
                NativeService<IConfigurationPreview>(store, "ConfigurationPreview")
        };
        return LocalManagementServer.StartAsync(options);
    }

    internal static Task<ExplorerHostServer> StartExplorerAsync(LocalManagementServer management) =>
        ExplorerHostServer.StartAsync(new ExplorerHostOptions
        {
            Port = 0,
            LocalManagement = new LocalManagementClientOptions
            {
                Capability = management.Capability,
                ConnectTimeout = TimeSpan.FromSeconds(2),
                RequestTimeout = TimeSpan.FromSeconds(45)
            }
        });

    // The Native host wires these internal adapters in Program.OpenChannelAsync. Reuse the
    // production implementations here without exposing them publicly or duplicating management logic.
    private static T? NativeService<T>(QueueMetadataStore? store, string name) where T : class
    {
        if (store is null)
        {
            return null;
        }

        var type = typeof(AmqpHost).Assembly.GetType($"ServiceBusLite.Administration.{name}", throwOnError: true)!;
        var constructor = type.GetConstructors(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)
            .Single(candidate => candidate.GetParameters() is [{ ParameterType: var parameterType }] &&
                parameterType == typeof(QueueMetadataStore));
        return (T)constructor.Invoke([store]);
    }

    private static string Connection(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
}

internal sealed record NativeHeadlessBroker(
    ServiceBusClient Client,
    string DataDirectory,
    int AmqpPort,
    Uri AdministrationEndpoint)
{
    public static async Task RunAsync(ITestOutputHelper output, bool sqlite, Func<NativeHeadlessBroker, Task> workflow)
    {
        var directory = Directory.CreateTempSubdirectory("sbl-ui-");
        try
        {
            var database = sqlite ? Path.Combine(directory.FullName, "broker.db") : null;
            using var store = new QueueMetadataStore(database);
            var config = await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json"));
            store.SeedQueues(ConfigJsonParser.Parse(config), output.WriteLine);

            using var reservation = new TcpListener(IPAddress.Loopback, 0);
            reservation.Start();
            var port = ((IPEndPoint)reservation.LocalEndpoint).Port;
            using var host = new AmqpHost(port, store);
            reservation.Stop();
            host.Start();
            await using var administration = await NativeAdministrationServer.StartAsync(store,
                isReady: () => host.IsReady, prometheusEnabled: false);
            output.WriteLine($"Headless storage: {(sqlite ? "SQLite" : "memory")}; AMQP: 127.0.0.1:{port}; " +
                $"HTTP: {administration.Endpoint}");
            var connection = $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;" +
                "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
            await using var client = new ServiceBusClient(connection,
                new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) } });
            await workflow(new NativeHeadlessBroker(client, directory.FullName, port, administration.Endpoint));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }
}
