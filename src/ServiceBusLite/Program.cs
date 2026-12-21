using ServiceBusLite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;

using var telemetry = Telemetry.StartIfEnabled();
using var store = new QueueMetadataStore(Environment.GetEnvironmentVariable("SERVICEBUSLITE_METADATA_PATH"));
var listenOnAllInterfaces = string.Equals(
    Environment.GetEnvironmentVariable("SERVICEBUSLITE_CONTAINER_BIND"), "true", StringComparison.OrdinalIgnoreCase);
var bindAddress = listenOnAllInterfaces ? "0.0.0.0" : "127.0.0.1";
BrokerConfiguration? config = null;
if (Environment.GetEnvironmentVariable("SERVICEBUSLITE_CONFIG_PATH") is { } configPath)
{
    config = ConfigJsonParser.Parse(await File.ReadAllTextAsync(configPath));
    store.SeedQueues(config, Console.Error.WriteLine);
}
else
{
    store.TryAdd(new QueueMetadata("orders",
        """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>"""));
}
using var host = new AmqpHost(5672, store, listenOnAllInterfaces);
foreach (var topic in config?.Topics ?? [])
    host.AddTopic(topic);
await using var admin = await QueueAdministrationServer.StartAsync(
    store, port: 5300, isReady: () => host.IsReady, listenOnAllInterfaces: listenOnAllInterfaces);
host.Start();
var storageMode = store.DatabasePath is null ? "in-memory" : "SQLite";
Console.WriteLine($"AMQP ready on {bindAddress}:5672. HTTP administration on {bindAddress}:5300. Message storage: {storageMode}.");
Console.Error.WriteLine("WARNING: development credentials are accepted without validation; use synthetic data only.");
await admin.WaitForShutdownAsync();
