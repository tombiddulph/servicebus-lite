using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using MassTransit;

namespace MassTransitProbe;

internal static class PersistenceProbe
{
    public static async Task RunAsync(string mode, int amqpPort, int adminPort)
    {
        var id = Environment.GetEnvironmentVariable("MASSTRANSIT_PERSISTENCE_ID");
        if (string.IsNullOrWhiteSpace(id))
        {
            throw new InvalidOperationException("MASSTRANSIT_PERSISTENCE_ID is required.");
        }

        static string Connection(int port) =>
            $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

        const string queue = "mt-persistence";
        var admin = new ServiceBusAdministrationClient(Connection(adminPort));
        if (mode == "persistence-send")
        {
            await admin.CreateQueueAsync(queue);
        }

        await using var client = new ServiceBusClient(Connection(amqpPort));
        var bus = Bus.Factory.CreateUsingAzureServiceBus(cfg =>
        {
            cfg.Host(new Uri("sb://localhost/"), client, admin);
            cfg.SetNamespaceSeparatorTo("_");
            cfg.OverrideDefaultBusEndpointQueueName("mt-persistence-bus");
            if (mode == "persistence-receive")
            {
                cfg.ReceiveEndpoint(queue, endpoint =>
                {
                    endpoint.ConfigureConsumeTopology = false;
                    endpoint.Consumer<QueueConsumer>();
                });
            }
        });

        try
        {
            await bus.StartAsync(TimeSpan.FromSeconds(30));
            if (mode == "persistence-send")
            {
                var sender = await bus.GetSendEndpoint(new Uri($"queue:{queue}"));
                await sender.Send(new QueueMessage(id));
                Console.WriteLine("Pending message enqueued before broker stop.");
            }
            else
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
                var received = await QueueConsumer.Received.Reader.ReadAsync(timeout.Token);
                if (received.Text != id)
                {
                    throw new InvalidOperationException(
                        "Unexpected pending message after broker restart."
                    );
                }
                Console.WriteLine("Pending message consumed after SQLite restart: OK");
            }
        }
        finally
        {
            await bus.StopAsync(TimeSpan.FromSeconds(20));
        }
    }
}
