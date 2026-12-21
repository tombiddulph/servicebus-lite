using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class ServiceBusRoundTripTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task TopicRoutesMatchingMessagesWithoutMutatingTheDefaultSubscription()
    {
        var topic = Broker.Configuration.ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events","Subscriptions":[
                {"Name":"all"},
                {"Name":"west","Rules":[{"Name":"western","Properties":{"FilterType":"Sql",
                    "SqlFilter":{"SqlExpression":"region = 'west'"},"Action":{"SqlExpression":"SET routed = 'yes'"}}}]}
            ]}]}]}}
            """).Topics.Single();
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.AddTopic(topic);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = new ServiceBusClient(ConnectionString(port), new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
        });
        await using var sender = client.CreateSender("events");
        await using var all = client.CreateReceiver("events", "all");
        await using var west = client.CreateReceiver("events", "west");
        var regions = new[] { "east", "west" };
        await sender.SendMessagesAsync(regions.Select(region => new ServiceBusMessage(region)
        {
            ApplicationProperties = { ["region"] = region }
        }), ct);
        foreach (var region in regions)
        {
            var original = await all.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(original);
            Assert.Equal(region, original.Body.ToString());
            Assert.False(original.ApplicationProperties.ContainsKey("routed"));
            await all.CompleteMessageAsync(original, ct);
        }
        var copy = await west.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(copy);
        Assert.Equal("west", copy.Body.ToString());
        Assert.Equal("yes", copy.ApplicationProperties["routed"]);
        await west.CompleteMessageAsync(copy, ct);
    }

    [Fact]
    public async Task AbandonRedeliversWithANewTokenAndDeadLetterMovesToSubqueue()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var ct = timeout.Token;
        await using var client = new ServiceBusClient(ConnectionString(port), new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
        });
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("retry"), ct);
        var first = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(first);
        Assert.Equal(1, first.DeliveryCount);
        Assert.True(first.LockedUntil > DateTimeOffset.UtcNow);
        await receiver.AbandonMessageAsync(first, cancellationToken: ct);
        var second = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(second);
        Assert.Equal(first.SequenceNumber, second.SequenceNumber);
        Assert.NotEqual(first.LockToken, second.LockToken);
        Assert.Equal(2, second.DeliveryCount);
        await receiver.DeadLetterMessageAsync(second, "invalid", "test reason", ct);
        await using var dlq = client.CreateReceiver("orders", new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.DeadLetter,
            ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete
        });
        var dead = await dlq.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(dead);
        Assert.Equal("retry", dead.Body.ToString());
        Assert.Equal("invalid", dead.DeadLetterReason);
        Assert.Equal("test reason", dead.DeadLetterErrorDescription);
        Assert.Null(await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct));
    }

    [Fact]
    public async Task AdminCreatedQueueIsImmediatelyAvailableAndDeletionInvalidatesTheSender()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        using var health = new HttpClient { BaseAddress = http.Endpoint };
        Assert.Equal(HttpStatusCode.ServiceUnavailable, (await health.GetAsync("health")).StatusCode);
        host.Start();
        Assert.Equal(HttpStatusCode.OK, (await health.GetAsync("health")).StatusCode);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var admin = new ServiceBusAdministrationClient(ConnectionString(http.Port));
        await admin.CreateQueueAsync("invoices", timeout.Token);
        await using var client = new ServiceBusClient(ConnectionString(port), new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
        });
        await using var sender = client.CreateSender("invoices");
        await using var receiver = client.CreateReceiver("invoices");
        await sender.SendMessageAsync(new ServiceBusMessage("invoice"), timeout.Token);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
        Assert.NotNull(received);
        Assert.Equal("invoice", received.Body.ToString());
        await receiver.CompleteMessageAsync(received, timeout.Token);
        await admin.DeleteQueueAsync("invoices", timeout.Token);
        // Deletion detaches active links; a racing send can observe the detach first.
        await Assert.ThrowsAsync<ServiceBusException>(() =>
            sender.SendMessageAsync(new ServiceBusMessage("stale"), timeout.Token));
        await using var fresh = client.CreateSender("invoices");
        var missing = await Assert.ThrowsAsync<ServiceBusException>(() =>
            fresh.SendMessageAsync(new ServiceBusMessage("missing"), timeout.Token));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, missing.Reason);
    }

    [Fact]
    public async Task SendsReceivesCompletesAndLeavesQueueEmpty()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();

        await using var client = new ServiceBusClient(ConnectionString(port), new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions
            {
                MaxRetries = 0,
                TryTimeout = CallTimeout
            }
        });
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        var body = Guid.NewGuid().ToString("N");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await sender.SendMessageAsync(new ServiceBusMessage(body), timeout.Token);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);

        Assert.NotNull(received);
        Assert.Equal(body, received.Body.ToString());

        Assert.False(string.IsNullOrEmpty(received.LockToken));
        await receiver.CompleteMessageAsync(received, timeout.Token);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), timeout.Token));
    }

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
