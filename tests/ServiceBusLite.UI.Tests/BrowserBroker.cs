using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit.Abstractions;

namespace ServiceBusLite.UI.Tests;

internal sealed record BrowserBroker(IPage Page, ServiceBusClient Client, string DataDirectory, int AmqpPort)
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
            await using var admin = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady,
                reader: host.CreateManagementReader(configFile: true));
            output.WriteLine($"Storage: {(sqlite ? "SQLite" : "memory")}; AMQP: 127.0.0.1:{port}; HTTP: {admin.Endpoint}");

            await using var client = new ServiceBusClient(
                $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
                new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) } });
            using var playwright = await Playwright.CreateAsync();
            await using var browser = await playwright.Chromium.LaunchAsync();
            await using var context = await browser.NewContextAsync(new() { BaseURL = admin.Endpoint.AbsoluteUri });
            var page = await context.NewPageAsync();
            await workflow(new BrowserBroker(page, client, directory.FullName, port));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }
}
