using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class RestartRecoveryTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan ReceiveTimeout = TimeSpan.FromSeconds(5);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Graceful_restart_reuses_amqp_port_and_preserves_only_durable_state(
        bool durable
    )
    {
        var directory = CreateTempDirectory();
        var databasePath = Path.Combine(directory, "queues.db");
        var port = GetFreeLoopbackPort();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        try
        {
            {
                using var store = durable
                    ? new QueueMetadataStore(databasePath)
                    : new QueueMetadataStore();
                using var host = new AmqpHost(port, store);
                await using var http = await QueueAdministrationServer.StartAsync(
                    store,
                    isReady: () => host.IsReady
                );
                host.Start();
                var admin = CreateAdminClient(http);
                await admin.CreateQueueAsync("lifecycle", timeout.Token);
                await using var client = NewClient(port);
                await using var sender = client.CreateSender("lifecycle");
                await sender.SendMessageAsync(
                    new ServiceBusMessage("before-restart"),
                    timeout.Token
                );
            }

            {
                using var store = durable
                    ? new QueueMetadataStore(databasePath)
                    : new QueueMetadataStore();
                using var host = new AmqpHost(port, store);
                await using var http = await QueueAdministrationServer.StartAsync(
                    store,
                    isReady: () => host.IsReady
                );
                host.Start();
                var admin = CreateAdminClient(http);
                if (!durable)
                {
                    await admin.CreateQueueAsync("lifecycle", timeout.Token);
                }

                await using var client = NewClient(port);
                await using var receiver = client.CreateReceiver("lifecycle");
                var received = await receiver.ReceiveMessageAsync(
                    TimeSpan.FromSeconds(2),
                    timeout.Token
                );
                if (durable)
                {
                    Assert.NotNull(received);
                    Assert.Equal("before-restart", received.Body.ToString());
                    await receiver.CompleteMessageAsync(received, timeout.Token);
                }
                else
                {
                    Assert.Null(received);
                }

                await receiver.CloseAsync(timeout.Token);
                await admin.DeleteQueueAsync("lifecycle", timeout.Token);
                await admin.CreateQueueAsync("lifecycle", timeout.Token);
                await using var fresh = client.CreateReceiver("lifecycle");
                Assert.Null(
                    await fresh.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), timeout.Token)
                );
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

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
                await using var http = await QueueAdministrationServer.StartAsync(
                    store,
                    isReady: () => host.IsReady
                );
                host.Start();
                var admin = CreateAdminClient(http);
                await admin.CreateQueueAsync(queue, timeout.Token);
                await using var client = NewClient(port);
                await using var sender = client.CreateSender(queue);
                await sender.SendMessageAsync(
                    new ServiceBusMessage("before-restart"),
                    timeout.Token
                );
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
                await using var http = await QueueAdministrationServer.StartAsync(
                    store,
                    isReady: () => host.IsReady
                );
                host.Start();
                var admin = CreateAdminClient(http);
                await admin.CreateQueueAsync(queue, timeout.Token);
                await using var client = NewClient(port);
                await using var sender = client.CreateSender(queue);
                await using var receiver = client.CreateReceiver(queue);
                await sender.SendMessageAsync(new ServiceBusMessage("poison"), timeout.Token);
                var message = await receiver.ReceiveMessageAsync(ReceiveTimeout, timeout.Token);
                Assert.NotNull(message);
                await receiver.DeadLetterMessageAsync(
                    message,
                    "invalid",
                    "test reason",
                    timeout.Token
                );
            }

            // Post-restart: the dead-letter queue must still hold the message with its reason.
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var port = GetFreeLoopbackPort();
                using var store = new QueueMetadataStore(databasePath);
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = NewClient(port);
                await using var dlq = client.CreateReceiver(
                    queue,
                    new ServiceBusReceiverOptions
                    {
                        SubQueue = SubQueue.DeadLetter,
                        ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete,
                    }
                );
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
                await using var http = await QueueAdministrationServer.StartAsync(
                    store,
                    isReady: () => host.IsReady
                );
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
                Assert.Null(
                    await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), timeout.Token)
                );
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public async Task Projected_sdk_properties_match_detail_after_sqlite_restart_on_main_and_dead_letter_pages()
    {
        var directory = CreateTempDirectory();
        var path = Path.Combine(directory, "queues.db");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        try
        {
            var port = GetFreeLoopbackPort();
            using (var store = new QueueMetadataStore(path))
            {
                Assert.True(store.TryAdd(new QueueMetadata("orders", AmqpHost.DefaultQueueXml)));
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = NewClient(port);
                await using var sender = client.CreateSender("orders");
                await using var receiver = client.CreateReceiver("orders");
                for (var i = 1; i <= 2; i++)
                {
                    await sender.SendMessageAsync(new ServiceBusMessage("body")
                    {
                        ApplicationProperties =
                        {
                            ["amount"] = i + 0.25m,
                            ["when"] = new DateTimeOffset(2026, 12, i, 12, 0, 0, TimeSpan.FromHours(2)).AddTicks(1234)
                        }
                    }, token);
                }
                var first = await receiver.ReceiveMessageAsync(ReceiveTimeout, token);
                Assert.NotNull(first);
                await receiver.DeadLetterMessageAsync(first, "invalid", "test reason", token);
            }

            using var reopened = new QueueMetadataStore(path);
            using var restarted = new AmqpHost(port, reopened);
            restarted.Start();
            var reader = restarted.CreateManagementReader();
            var orders = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), token)).Items).Id;
            foreach (var subqueue in new[] { Subqueue.Main, Subqueue.DeadLetter })
            {
                var page = await reader.ListMessagesAsync(new(orders, subqueue)
                {
                    PropertyNames = ["amount", "when", "DeadLetterReason"]
                }, token);
                var row = Assert.Single(page.Items);
                var detail = await reader.GetMessageAsync(row.Key, token);
                Assert.Equal("decimal128", detail.ApplicationProperties["amount"].Type);
                Assert.Equal("com.microsoft:datetime-offset", detail.ApplicationProperties["when"].Type);
                Assert.NotNull(row.PropertyValues);
                foreach (var name in new[] { "amount", "when" })
                {
                    Assert.Equal(detail.ApplicationProperties[name].Value, row.PropertyValues[name]);
                }
                Assert.Equal(subqueue == Subqueue.DeadLetter ? "invalid" : null,
                    row.PropertyValues.GetValueOrDefault("DeadLetterReason"));
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static ServiceBusClient NewClient(int port) =>
        new(
            ConnectionString(port),
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions
                {
                    MaxRetries = 0,
                    TryTimeout = CallTimeout,
                },
            }
        );

    private static ServiceBusAdministrationClient CreateAdminClient(
        QueueAdministrationServer server
    ) =>
        new(
            ConnectionString(server.Port),
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = CallTimeout },
            }
        );

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static string CreateTempDirectory() =>
        Directory.CreateTempSubdirectory("servicebus-lite-").FullName;
}
