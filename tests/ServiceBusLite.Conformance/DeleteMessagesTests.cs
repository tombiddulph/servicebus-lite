using System.Net;
using System.Net.Sockets;
using System.Reflection;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;
using AdminQueueProperties = Azure.Messaging.ServiceBus.Administration.QueueProperties;

namespace ServiceBusLite.Conformance;

public sealed class DeleteMessagesTests
{
    private static readonly MethodInfo DeleteMessagesMethod =
        typeof(ServiceBusReceiver).GetMethod(
            "DeleteMessagesAsync",
            BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public,
            [typeof(int), typeof(DateTimeOffset?), typeof(CancellationToken)])
        ?? throw new MissingMethodException(typeof(ServiceBusReceiver).FullName, "DeleteMessagesAsync");

    private static readonly MethodInfo PurgeMessagesMethod =
        typeof(ServiceBusReceiver).GetMethod(
            "PurgeMessagesAsync",
            BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public,
            [typeof(DateTimeOffset?), typeof(CancellationToken)])
        ?? throw new MissingMethodException(typeof(ServiceBusReceiver).FullName, "PurgeMessagesAsync");

    private static Task<int> DeleteMessagesAsync(
        ServiceBusReceiver receiver,
        int messageCount,
        DateTimeOffset? beforeEnqueueTime = null,
        CancellationToken cancellationToken = default) =>
        (Task<int>)DeleteMessagesMethod.Invoke(receiver, [messageCount, beforeEnqueueTime, cancellationToken])!;

    private static Task<int> PurgeMessagesAsync(
        ServiceBusReceiver receiver,
        DateTimeOffset? beforeEnqueueTime = null,
        CancellationToken cancellationToken = default) =>
        (Task<int>)PurgeMessagesMethod.Invoke(receiver, [beforeEnqueueTime, cancellationToken])!;

    [Fact]
    public async Task SdkDeleteMessagesHonoursCapCutoffAndPreservesLockedDeferredAndScheduled()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        Assert.Equal(0, await DeleteMessagesAsync(receiver, 10, DateTimeOffset.UtcNow.AddMinutes(1), ct));

        await sender.SendMessageAsync(new ServiceBusMessage("deferred"), ct);
        var toDefer = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(toDefer);
        await receiver.DeferMessageAsync(toDefer, cancellationToken: ct);

        await sender.SendMessageAsync(new ServiceBusMessage("locked"), ct);
        var held = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(held);

        await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled"), DateTimeOffset.UtcNow.AddMinutes(5), ct);

        await sender.SendMessageAsync(new ServiceBusMessage("old-1"), ct);
        await Task.Delay(25, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("old-2"), ct);
        await Task.Delay(25, ct);
        var cutoff = DateTimeOffset.UtcNow;
        await Task.Delay(25, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("new-1"), ct);

        Assert.Equal(1, await DeleteMessagesAsync(receiver, 1, cutoff, ct));
        Assert.Equal(1, await DeleteMessagesAsync(receiver, 10, cutoff, ct));
        Assert.Equal(0, await DeleteMessagesAsync(receiver, 10, cutoff, ct));

        var remaining = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(remaining);
        Assert.Equal("new-1", remaining.Body.ToString());
        await receiver.CompleteMessageAsync(remaining, ct);

        await receiver.CompleteMessageAsync(held, ct);
        var deferred = await receiver.ReceiveDeferredMessageAsync(toDefer.SequenceNumber, ct);
        Assert.Equal("deferred", deferred.Body.ToString());
        await receiver.CompleteMessageAsync(deferred, ct);
    }

    [Fact]
    public async Task SdkPurgeMessagesLoopsAcrossMultipleBatches()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        const int total = 525;
        var batch = new List<ServiceBusMessage>(total);
        for (int i = 0; i < total; i++)
        {
            batch.Add(new ServiceBusMessage($"msg-{i}"));
        }

        await sender.SendMessagesAsync(batch, ct);

        int purged = await PurgeMessagesAsync(receiver, DateTimeOffset.UtcNow.AddMinutes(1), ct);
        Assert.Equal(total, purged);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
    }

    [Fact]
    public async Task SdkDeleteAndPurgeWorkForSubscriptionsAndDeadLetterSubqueue()
    {
        var config = ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"events","Subscriptions":[
              {"Name":"sub-a"},
              {"Name":"sub-b"}
            ]}]}]}}
            """);
        using var store = new QueueMetadataStore();
        store.SeedQueues(config, message => Assert.Fail(message));
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port, store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("events");
        await using var subA = client.CreateReceiver("events", "sub-a");
        await using var subB = client.CreateReceiver("events", "sub-b");
        await using var dlqA = client.CreateReceiver("events", "sub-a", new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.DeadLetter,
        });

        await sender.SendMessageAsync(new ServiceBusMessage("a-1"), ct);
        await sender.SendMessageAsync(new ServiceBusMessage("a-2"), ct);
        await sender.SendMessageAsync(new ServiceBusMessage("a-3"), ct);

        var dead = await subA.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(dead);
        await subA.DeadLetterMessageAsync(dead, "bad", "reason", ct);

        Assert.Equal(2, await PurgeMessagesAsync(subA, DateTimeOffset.UtcNow.AddMinutes(1), ct));
        Assert.Null(await subA.PeekMessageAsync(cancellationToken: ct));

        // Sibling subscription is untouched.
        var bMessages = await subB.PeekMessagesAsync(10, cancellationToken: ct);
        Assert.Equal(3, bMessages.Count);

        // DLQ deletion works independently.
        Assert.Equal(1, await DeleteMessagesAsync(dlqA, 5, DateTimeOffset.UtcNow.AddMinutes(1), ct));
        Assert.Null(await dlqA.PeekMessageAsync(cancellationToken: ct));
    }

    [Fact]
    public async Task SdkDeleteMessagesRejectsSuspendedQueue()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-delete-status-");
        try
        {
            var dbPath = Path.Combine(directory.FullName, "queues.db");
            var port = GetFreeLoopbackPort();
            using var store = new QueueMetadataStore(dbPath);
            using var host = new AmqpHost(port, store);
            await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
            host.Start();
            var admin = CreateAdminClient(http);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;

            await admin.CreateQueueAsync("guarded", ct);
            await using var client = CreateClient(port);
            await using var sender = client.CreateSender("guarded");
            await using var receiver = client.CreateReceiver("guarded");
            await sender.SendMessageAsync(new ServiceBusMessage("keep"), ct);

            AdminQueueProperties props = await admin.GetQueueAsync("guarded", ct);
            props.Status = EntityStatus.ReceiveDisabled;
            await admin.UpdateQueueAsync(props, ct);

            var receiveDisabledEx = await Assert.ThrowsAsync<ServiceBusException>(() =>
                DeleteMessagesAsync(receiver, 5, DateTimeOffset.UtcNow.AddMinutes(1), ct));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, receiveDisabledEx.Reason);

            props.Status = EntityStatus.Disabled;
            await admin.UpdateQueueAsync(props, ct);

            var disabledEx = await Assert.ThrowsAsync<ServiceBusException>(() =>
                DeleteMessagesAsync(receiver, 5, DateTimeOffset.UtcNow.AddMinutes(1), ct));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, disabledEx.Reason);

            props.Status = EntityStatus.Active;
            await admin.UpdateQueueAsync(props, ct);

            Assert.Equal(1, await DeleteMessagesAsync(receiver, 5, DateTimeOffset.UtcNow.AddMinutes(1), ct));
        }
        finally
        {
            Directory.Delete(directory.FullName, recursive: true);
        }
    }

    [Fact]
    public async Task SdkDeleteMessagesPersistsAcrossHostRestart()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-delete-persist-");
        try
        {
            var dbPath = Path.Combine(directory.FullName, "queues.db");
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;

            {
                var port = GetFreeLoopbackPort();
                using var store = new QueueMetadataStore(dbPath);
                using var host = new AmqpHost(port, store);
                await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
                host.Start();
                var admin = CreateAdminClient(http);
                await admin.CreateQueueAsync("durable", ct);
                await using var client = CreateClient(port);
                await using var sender = client.CreateSender("durable");
                await using var receiver = client.CreateReceiver("durable");

                await sender.SendMessageAsync(new ServiceBusMessage("gone-1"), ct);
                await sender.SendMessageAsync(new ServiceBusMessage("gone-2"), ct);
                await Task.Delay(25, ct);
                var cutoff = DateTimeOffset.UtcNow;
                await Task.Delay(25, ct);
                await sender.SendMessageAsync(new ServiceBusMessage("stays"), ct);

                Assert.Equal(2, await DeleteMessagesAsync(receiver, 10, cutoff, ct));
            }

            {
                var port = GetFreeLoopbackPort();
                using var store = new QueueMetadataStore(dbPath);
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = CreateClient(port);
                await using var receiver = client.CreateReceiver("durable");
                var surviving = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                Assert.NotNull(surviving);
                Assert.Equal("stays", surviving.Body.ToString());
                await receiver.CompleteMessageAsync(surviving, ct);
                Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
            }
        }
        finally
        {
            Directory.Delete(directory.FullName, recursive: true);
        }
    }

    [Fact]
    public async Task SdkSessionReceiverDeleteMessagesScopesToAcceptedSession()
    {
        var config = ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[
              {"Name":"session-q","Properties":{"RequiresSession":true}}
            ]}]}}
            """);
        using var store = new QueueMetadataStore();
        store.SeedQueues(config, message => Assert.Fail(message));
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port, store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("session-q");
        await sender.SendMessageAsync(new ServiceBusMessage("s1-a") { SessionId = "s1" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("s1-b") { SessionId = "s1" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("s2-a") { SessionId = "s2" }, ct);

        await using (var s1 = await client.AcceptSessionAsync("session-q", "s1", cancellationToken: ct))
        {
            Assert.Equal(2, await DeleteMessagesAsync(s1, 10, DateTimeOffset.UtcNow.AddMinutes(1), ct));
            Assert.Null(await s1.PeekMessageAsync(cancellationToken: ct));
        }

        await using (var s2 = await client.AcceptSessionAsync("session-q", "s2", cancellationToken: ct))
        {
            var remaining = await s2.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(remaining);
            Assert.Equal("s2-a", remaining.Body.ToString());
            await s2.CompleteMessageAsync(remaining, ct);
        }
    }

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static ServiceBusClient CreateClient(int port) =>
        new(ConnectionString(port),
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });

    private static ServiceBusAdministrationClient CreateAdminClient(QueueAdministrationServer server) =>
        new(ConnectionString(server.Port),
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) },
            });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
