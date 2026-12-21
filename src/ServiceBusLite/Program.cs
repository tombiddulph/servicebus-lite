using ServiceBusLite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;

using var telemetry = Telemetry.StartIfEnabled();
using var store = new QueueMetadataStore(Environment.GetEnvironmentVariable("SERVICEBUSLITE_METADATA_PATH"));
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
using var host = new AmqpHost(5672, store);
foreach (var topic in config?.Topics ?? [])
    host.AddTopic(topic);
await using var admin = await QueueAdministrationServer.StartAsync(store, port: 5300, isReady: () => host.IsReady);
host.Start();
Console.WriteLine("AMQP ready on 127.0.0.1:5672. HTTP administration on 127.0.0.1:5300. Messages are volatile.");
await admin.WaitForShutdownAsync();
