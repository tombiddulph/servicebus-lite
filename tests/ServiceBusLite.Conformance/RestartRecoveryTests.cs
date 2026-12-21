using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class RestartRecoveryTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan ReceiveTimeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task Enqueued_message_survives_restart_and_is_completed()
    {
        var directory = CreateTempDirectory();
        var databasePath = Path.Combine(directory, "queues.db");
        try
        {
            const string queue = "recoverable";

            // Pre-restart: create the queue and send one message through the AMQP host.
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var port = GetFreeLoopbackPort();
                using var store = new QueueMetadataStore(databasePath);
                using var host = new AmqpHost(port, store);
                await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
                host.Start();
                var admin = CreateAdminClient(http);
                await admin.CreateQueueAsync(queue, timeout.Token);
                await using var client = NewClient(port);
                await using var sender = client.CreateSender(queue);
                await sender.SendMessageAsync(new ServiceBusMessage("before-restart"), timeout.Token);
            }

            // Post-restart: the message must still be deliverable from the same file.
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var port = GetFreeLoopbackPort();
                using var store = new QueueMetadataStore(databasePath);
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = NewClient(port);
                await using var receiver = client.CreateReceiver(queue);
                var received = await receiver.ReceiveMessageAsync(ReceiveTimeout, timeout.Token);
                Assert.NotNull(received);
                Assert.Equal("before-restart", received.Body.ToString());
                await receiver.CompleteMessageAsync(received, timeout.Token);
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public async Task Dead_lettered_message_survives_restart()
    {
        var directory = CreateTempDirectory();
        var databasePath = Path.Combine(directory, "queues.db");
        try
        {
            const string queue = "recoverable";

            // Pre-restart: send a message and dead-letter it.
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var port = GetFreeLoopbackPort();
                using var store = new QueueMetadataStore(databasePath);
                using var host = new AmqpHost(port, store);
                await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
                host.Start();
                var admin = CreateAdminClient(http);
                await admin.CreateQueueAsync(queue, timeout.Token);
                await using var client = NewClient(port);
                await using var sender = client.CreateSender(queue);
                await using var receiver = client.CreateReceiver(queue);
                await sender.SendMessageAsync(new ServiceBusMessage("poison"), timeout.Token);
                var message = await receiver.ReceiveMessageAsync(ReceiveTimeout, timeout.Token);
                Assert.NotNull(message);
                await receiver.DeadLetterMessageAsync(message, "invalid", "test reason", timeout.Token);
            }

            // Post-restart: the dead-letter queue must still hold the message with its reason.
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var port = GetFreeLoopbackPort();
                using var store = new QueueMetadataStore(databasePath);
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = NewClient(port);
                await using var dlq = client.CreateReceiver(queue, new ServiceBusReceiverOptions
                {
                    SubQueue = SubQueue.DeadLetter,
                    ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete,
                });
                var dead = await dlq.ReceiveMessageAsync(ReceiveTimeout, timeout.Token);
                Assert.NotNull(dead);
                Assert.Equal("poison", dead.Body.ToString());
                Assert.Equal("invalid", dead.DeadLetterReason);
                Assert.Equal("test reason", dead.DeadLetterErrorDescription);
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public async Task Deleted_then_recreated_queue_does_not_leak_stored_messages()
    {
        var directory = CreateTempDirectory();
        var databasePath = Path.Combine(directory, "queues.db");
        try
        {
            const string queue = "recycled";

            // Create, send, delete and recreate the queue in one session.
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var port = GetFreeLoopbackPort();
                using var store = new QueueMetadataStore(databasePath);
                using var host = new AmqpHost(port, store);
                await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
                host.Start();
                var admin = CreateAdminClient(http);
                await admin.CreateQueueAsync(queue, timeout.Token);
                await using var client = NewClient(port);
                await using var sender = client.CreateSender(queue);
                await sender.SendMessageAsync(new ServiceBusMessage("stale"), timeout.Token);
                await admin.DeleteQueueAsync(queue, timeout.Token);
                await admin.CreateQueueAsync(queue, timeout.Token);
            }

            // A restart must not resurrect the message that predated the delete.
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var port = GetFreeLoopbackPort();
                using var store = new QueueMetadataStore(databasePath);
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = NewClient(port);
                await using var receiver = client.CreateReceiver(queue);
                Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), timeout.Token));
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static ServiceBusClient NewClient(int port) =>
        new(ConnectionString(port), new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout },
        });

    private static ServiceBusAdministrationClient CreateAdminClient(QueueAdministrationServer server) =>
        new(ConnectionString(server.Port), new ServiceBusAdministrationClientOptions
        {
            Retry = { MaxRetries = 0, NetworkTimeout = CallTimeout },
        });

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static string CreateTempDirectory() => Directory.CreateTempSubdirectory("servicebus-lite-").FullName;
}
