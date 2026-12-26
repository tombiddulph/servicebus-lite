using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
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
        var config = Broker.Configuration.ConfigJsonParser.Parse(
            await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json")));
        using var store = new QueueMetadataStore();
        store.SeedQueues(config, _ => throw new InvalidOperationException("The sample must seed cleanly."));
        Assert.NotNull(store.Get("orders"));
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port, store);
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
    public async Task AdminDeliverySettingsApplyWithoutReplacingTheQueue()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = new ServiceBusAdministrationClient(ConnectionString(http.Port));
        await admin.CreateQueueAsync(new CreateQueueOptions("invoices")
        {
            LockDuration = TimeSpan.FromSeconds(30),
            DefaultMessageTimeToLive = TimeSpan.FromMinutes(10),
            MaxDeliveryCount = 2
        }, ct);
        await using var client = new ServiceBusClient(ConnectionString(port), new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
        });
        await using var sender = client.CreateSender("invoices");
        await using var receiver = client.CreateReceiver("invoices");
        await using var deadLetters = client.CreateReceiver("invoices", new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.DeadLetter
        });

        await sender.SendMessageAsync(new ServiceBusMessage("retry") { TimeToLive = TimeSpan.FromHours(1) }, ct);
        var peeked = await receiver.PeekMessageAsync(cancellationToken: ct);
        Assert.NotNull(peeked);
        Assert.Equal(TimeSpan.FromMinutes(10), peeked.ExpiresAt - peeked.EnqueuedTime);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(message);
        Assert.Equal(peeked.ExpiresAt, message.ExpiresAt);
        Assert.InRange(message.LockedUntil - DateTimeOffset.UtcNow, TimeSpan.FromSeconds(20), TimeSpan.FromSeconds(31));
        var properties = (await admin.GetQueueAsync("invoices", ct)).Value;
        properties.MaxDeliveryCount = 1;
        properties.DefaultMessageTimeToLive = TimeSpan.FromSeconds(1);
        properties.DeadLetteringOnMessageExpiration = true;
        await admin.UpdateQueueAsync(properties, ct);
        await receiver.AbandonMessageAsync(message, cancellationToken: ct);

        var exhausted = await deadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(exhausted);
        Assert.Equal("retry", exhausted.Body.ToString());
        Assert.Equal("MaxDeliveryCountExceeded", exhausted.DeadLetterReason);
        await deadLetters.CompleteMessageAsync(exhausted, ct);

        await sender.SendMessageAsync(new ServiceBusMessage("expire"), ct);
        var expired = await deadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(expired);
        Assert.Equal("expire", expired.Body.ToString());
        Assert.Equal("MessageTimeToLiveExpired", expired.DeadLetterReason);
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

    [Fact]
    public async Task DevelopmentClientCanUseLinksAfterIdleAndReplaceClosedLinks()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();

        // Allow scheduler headroom for AMQP heartbeats on busy CI runners.
        // Stay quiet beyond the negotiated timeout to exercise the heartbeat.
        var idleTimeout = TimeSpan.FromSeconds(5);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(35));
        var ct = timeout.Token;
        await using var client = new ServiceBusClient(ConnectionString(port), new ServiceBusClientOptions
        {
            TransportType = ServiceBusTransportType.AmqpTcp,
            ConnectionIdleTimeout = idleTimeout,
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
        });
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await RoundTripAsync(sender, receiver, "before idle");
        var beforeIdle = host.GetAmqpSnapshot();
        var connectionId = Assert.Single(beforeIdle.Connections).Id;
        var originalLinks = beforeIdle.Links.Select(link => link.Id).Order().ToArray();
        Assert.Equal(2, originalLinks.Length);

        await Task.Delay(idleTimeout * 2, ct);
        await RoundTripAsync(sender, receiver, "after idle");
        var afterIdle = host.GetAmqpSnapshot();
        Assert.Equal(connectionId, Assert.Single(afterIdle.Connections).Id);
        Assert.Equal(originalLinks, afterIdle.Links.Select(link => link.Id).Order().ToArray());
        await receiver.CloseAsync(ct);
        await sender.CloseAsync(ct);

        await using var replacementSender = client.CreateSender("orders");
        await using var replacementReceiver = client.CreateReceiver("orders");
        await RoundTripAsync(replacementSender, replacementReceiver, "after detach");
        // The detach notifications can arrive after the replacement links open.
        var replaced = host.GetAmqpSnapshot();
        while (replaced.Links.Any(link => originalLinks.Contains(link.Id)))
        {
            await Task.Delay(10, ct);
            replaced = host.GetAmqpSnapshot();
        }
        Assert.Equal(2, replaced.Links.Count);

        async Task RoundTripAsync(ServiceBusSender activeSender, ServiceBusReceiver activeReceiver, string body)
        {
            await activeSender.SendMessageAsync(new ServiceBusMessage(body), ct);
            var received = await activeReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(received);
            Assert.Equal(body, received.Body.ToString());
            await activeReceiver.CompleteMessageAsync(received, ct);
        }
    }

    [Fact]
    public async Task WebSocketSenderSharesQueueWithTcpReceiver()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var server = await Native.Administration.NativeAdministrationServer.StartAsync(
            host.Store, hooks: new Native.Administration.NativeAdministrationHooks { WebSocketListener = host.Listener });
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await using var ws = new ServiceBusClient(ConnectionString(port), new ServiceBusClientOptions
        {
            TransportType = ServiceBusTransportType.AmqpWebSockets,
            CustomEndpointAddress = new Uri($"ws://127.0.0.1:{server.Port}"),
            WebProxy = new WebProxy(),
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
        });
        await using var tcp = new ServiceBusClient(ConnectionString(port));
        await using var sender = ws.CreateSender("orders");
        await using var receiver = tcp.CreateReceiver("orders");
        var body = new string('x', 128 * 1024);
        await sender.SendMessageAsync(new ServiceBusMessage(body), timeout.Token);
        var received = await receiver.ReceiveMessageAsync(CallTimeout, timeout.Token);
        Assert.NotNull(received);
        Assert.Equal(body, received.Body.ToString());
        await receiver.CompleteMessageAsync(received, timeout.Token);
    }

    [Fact]
    public async Task TcpPortRejectsAmqpWebSockets()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await using var client = new ServiceBusClient(ConnectionString(port), new ServiceBusClientOptions
        {
            TransportType = ServiceBusTransportType.AmqpWebSockets,
            WebProxy = new WebProxy(),
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(5) }
        });
        await using var sender = client.CreateSender("orders");
        await Assert.ThrowsAsync<WebSocketException>(() =>
            sender.SendMessageAsync(new ServiceBusMessage("unsupported transport"), timeout.Token));
    }

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
