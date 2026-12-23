using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Transactions;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class QueueConcurrencyTests
{
    private static readonly TransactionOptions Serializable = new()
    {
        IsolationLevel = IsolationLevel.Serializable
    };

    [Fact]
    public async Task Blocked_queue_lock_does_not_block_another_queue_or_management_inspection()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        var blocked = new Broker.MessageQueue("blocked");
        var active = new Broker.MessageQueue("active");
        RegisterQueue(host, blocked, true);
        RegisterQueue(host, active, true);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim(false);
        var blocker = new Thread(() =>
        {
            lock (QueueSyncRoot(blocked))
            {
                entered.SetResult();
                release.Wait();
            }
        }) { IsBackground = true };
        blocker.Start();
        await entered.Task.WaitAsync(ct);
        try
        {
            await using var client = CreateClient(port);
            await using var sender = client.CreateSender("active");
            await using var receiver = client.CreateReceiver("active");
            var send = sender.SendMessageAsync(new ServiceBusMessage("unblocked"), ct);
            var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(received);
            Assert.Equal("unblocked", received.Body.ToString());
            await send.WaitAsync(ct);
            await receiver.CompleteMessageAsync(received, ct);

            var reader = host.CreateManagementReader();
            var entity = Assert.Single((await reader.ListEntitiesAsync(new(Management.EntityKind.Queue), ct)).Items,
                item => item.Id.Name.Equals("active", StringComparison.OrdinalIgnoreCase)).Id;
            var counts = await reader.GetCountsAsync(entity, ct);
            Assert.Equal(0, counts.Active);
            Assert.Empty((await reader.ListMessagesAsync(new(entity), ct)).Items);
        }
        finally
        {
            release.Set();
            blocker.Join();
        }
    }

    [Fact]
    public async Task Independent_queues_send_receive_and_settle_concurrently_without_errors()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        var names = Enumerable.Range(0, 4).Select(index => $"parallel-{index}").ToArray();
        foreach (var name in names)
        {
            RegisterQueue(host, new Broker.MessageQueue(name), true);
        }
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        await using var client = CreateClient(port);

        async Task RunAsync(string queueName, int worker)
        {
            await using var sender = client.CreateSender(queueName);
            await using var receiver = client.CreateReceiver(queueName,
                new ServiceBusReceiverOptions { PrefetchCount = 0 });
            var messages = Enumerable.Range(0, 40)
                .Select(index => new ServiceBusMessage($"{queueName}-{index}") { MessageId = $"{worker}-{index}" })
                .ToArray();
            await sender.SendMessagesAsync(messages, ct);
            var seen = new HashSet<string>(StringComparer.Ordinal);
            while (seen.Count < messages.Length)
            {
                var batch = await receiver.ReceiveMessagesAsync(4, TimeSpan.FromSeconds(5), ct);
                Assert.NotEmpty(batch);
                foreach (var message in batch)
                {
                    Assert.True(seen.Add(message.MessageId));
                    await receiver.CompleteMessageAsync(message, ct);
                }
            }
            Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
        }

        await Task.WhenAll(names.Select((name, index) => RunAsync(name, index))).WaitAsync(ct);
    }

    [Fact]
    public async Task Concurrent_cross_entity_transactions_commit_without_lock_order_deadlock()
    {
        var port = FreePort();
        var config = ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"left","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}},
              {"Name":"right","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
            ]}]}}
            """);
        using var store = new QueueMetadataStore();
        store.SeedQueues(config, warning => throw new InvalidOperationException(warning));
        using var host = new AmqpHost(port, store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        await using var client = CreateClient(port, crossEntity: true);
        await using var leftSender = client.CreateSender("left");
        await using var rightSender = client.CreateSender("right");
        await using var leftReceiver = client.CreateReceiver("left",
            new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await using var rightReceiver = client.CreateReceiver("right",
            new ServiceBusReceiverOptions { PrefetchCount = 0 });

        await leftSender.SendMessageAsync(new ServiceBusMessage("left-origin") { MessageId = "left-origin" }, ct);
        await rightSender.SendMessageAsync(new ServiceBusMessage("right-origin") { MessageId = "right-origin" }, ct);
        var left = await leftReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        var right = await rightReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(left);
        Assert.NotNull(right);

        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task MoveAsync(ServiceBusReceiver source, ServiceBusSender destination, ServiceBusReceivedMessage message,
            string body)
        {
            await start.Task.WaitAsync(ct);
            using var scope = new TransactionScope(TransactionScopeOption.Required, Serializable,
                TransactionScopeAsyncFlowOption.Enabled);
            await source.CompleteMessageAsync(message, ct);
            await destination.SendMessageAsync(new ServiceBusMessage(body) { MessageId = body }, ct);
            scope.Complete();
        }

        var first = MoveAsync(leftReceiver, rightSender, left, "from-left");
        var second = MoveAsync(rightReceiver, leftSender, right, "from-right");
        start.SetResult();
        await Task.WhenAll(first, second).WaitAsync(ct);

        var leftArrival = await leftReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        var rightArrival = await rightReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(leftArrival);
        Assert.NotNull(rightArrival);
        Assert.Equal("from-right", leftArrival.Body.ToString());
        Assert.Equal("from-left", rightArrival.Body.ToString());
        await leftReceiver.CompleteMessageAsync(leftArrival, ct);
        await rightReceiver.CompleteMessageAsync(rightArrival, ct);
        Assert.Null(await leftReceiver.PeekMessageAsync(cancellationToken: ct));
        Assert.Null(await rightReceiver.PeekMessageAsync(cancellationToken: ct));
    }

    [Fact]
    public async Task Concurrent_waiting_receivers_wake_for_concurrent_senders_without_missed_wakes()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        var receivers = new ServiceBusReceiver[4];
        var senders = new ServiceBusSender[4];
        try
        {
            for (var index = 0; index < receivers.Length; index++)
            {
                receivers[index] = client.CreateReceiver("orders",
                    new ServiceBusReceiverOptions { PrefetchCount = 0 });
                senders[index] = client.CreateSender("orders");
            }

            for (var round = 0; round < 10; round++)
            {
                var pending = receivers.Select(receiver =>
                    receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(500), ct)).ToArray();
                await Task.Delay(10, ct);
                await Task.WhenAll(senders.Select((sender, index) =>
                    sender.SendMessageAsync(new ServiceBusMessage($"{round}-{index}")
                    {
                        MessageId = $"{round}-{index}"
                    }, ct))).WaitAsync(ct);
                var received = await Task.WhenAll(pending).WaitAsync(ct);
                Assert.All(received, message => Assert.NotNull(message));
                Assert.Equal(receivers.Length, received.Select(message => message!.MessageId).Distinct().Count());
                foreach (var (receiver, message) in receivers.Zip(received, (receiver, message) => (receiver, message!)))
                {
                    await receiver.CompleteMessageAsync(message, ct);
                }
            }
        }
        finally
        {
            foreach (var receiver in receivers)
            {
                if (receiver is not null)
                {
                    await receiver.DisposeAsync();
                }
            }
            foreach (var sender in senders)
            {
                if (sender is not null)
                {
                    await sender.DisposeAsync();
                }
            }
        }
    }

    [Fact]
    public async Task Topic_scheduler_pulse_does_not_invert_with_topology_or_queue_locks()
    {
        var port = FreePort();
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
                {"Name":"events","Subscriptions":[{"Name":"all"}]}
            ]}]}}
            """), warning => throw new InvalidOperationException(warning));
        using var host = new AmqpHost(port, store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var reader = host.CreateManagementReader();
        var topic = Assert.Single((await reader.ListEntitiesAsync(
            new(ServiceBusLite.Management.EntityKind.Topic), ct)).Items).Id;

        var locked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim(false);
        var blocker = new Thread(() =>
        {
            lock (store.QueueSync)
            {
                locked.SetResult();
                release.Wait();
            }
        }) { IsBackground = true };
        blocker.Start();
        await locked.Task.WaitAsync(ct);
        try
        {
            var send = ((ServiceBusLite.Management.IMessageSender)reader).SendAsync(
                new ServiceBusLite.Management.SendRequest(topic, "scheduled"u8.ToArray(),
                    ScheduledFor: DateTimeOffset.UtcNow.AddHours(1)), ct);
            await send.WaitAsync(TimeSpan.FromSeconds(5), ct);
            var counts = await reader.GetCountsAsync(topic, ct).WaitAsync(TimeSpan.FromSeconds(5), ct);
            Assert.Equal(1, counts.Scheduled);
            var page = await reader.ListMessagesAsync(
                new(topic), ct).WaitAsync(TimeSpan.FromSeconds(5), ct);
            Assert.Single(page.Items);
        }
        finally
        {
            release.Set();
            blocker.Join();
        }
    }

    private static ServiceBusClient CreateClient(int port, bool crossEntity = false) => new(
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusClientOptions
        {
            EnableCrossEntityTransactions = crossEntity,
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
        });

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "RegisterQueue")]
    private static extern void RegisterQueue(AmqpHost host, Broker.MessageQueue queue, bool allowSend);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_SyncRoot")]
    private static extern Lock QueueSyncRoot(Broker.MessageQueue queue);

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
