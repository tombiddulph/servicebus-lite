using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class EventDrivenReceiveTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task Waiting_sdk_receiver_wakes_when_a_message_arrives()
    {
        await using var host = await ServiceBusLiteHost.StartAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await host.Administration.CreateQueueAsync("orders", ct);
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        // Warm up both AMQP links (and CBS auth) so the timed send measures queue wake-up, not lazy link attach.
        await sender.SendMessageAsync(new ServiceBusMessage("warmup"), ct);
        var warmup = await receiver.ReceiveMessageAsync(Wait, ct);
        Assert.NotNull(warmup);
        Assert.Equal("warmup", warmup.Body.ToString());
        await receiver.CompleteMessageAsync(warmup, ct);

        var pending = receiver.ReceiveMessageAsync(Wait, ct);
        await Task.Delay(100, ct);
        Assert.False(pending.IsCompleted);
        var stopwatch = Stopwatch.StartNew();
        await sender.SendMessageAsync(new ServiceBusMessage("woken"), ct);
        var received = await pending;
        stopwatch.Stop();
        Assert.NotNull(received);
        Assert.Equal("woken", received.Body.ToString());
        Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(2),
            $"Waiting receiver took {stopwatch.Elapsed.TotalMilliseconds:F1} ms to wake.");
        await receiver.CompleteMessageAsync(received, ct);
        await receiver.CloseAsync(ct);
    }

    [Fact]
    public async Task Waiting_management_receive_wakes_on_send_and_cleans_up_cancellation()
    {
        var time = new CountingTimeProvider();
        using var host = new AmqpHost(FreePort(), timeProvider: time);
        host.Start();
        var reader = host.CreateManagementReader();
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        using var session = ((IManagementReceiver)reader).CreateSession();
        var send = (IMessageSender)reader;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;

        var pending = session.ReceiveAsync(new(queue, WaitSeconds: 5), ct);
        await Task.Delay(50, ct);
        Assert.False(pending.IsCompleted);
        Assert.Equal(0, time.CallbackCount);
        var stopwatch = Stopwatch.StartNew();
        await send.SendAsync(new(queue, "management"u8.ToArray()), ct);
        var result = await pending;
        stopwatch.Stop();
        var delivery = Assert.Single(result.Items);
        Assert.Equal("management"u8.ToArray(), delivery.Message.Body.ToArray());
        Assert.Equal(0, time.CallbackCount);
        Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(2),
            $"Waiting management receive took {stopwatch.Elapsed.TotalMilliseconds:F1} ms to wake.");
        Assert.Equal(SettlementOutcome.Succeeded,
            Assert.Single(await session.SettleAsync(new(queue, [delivery.Handle!.Value], SettlementAction.Complete), ct)).Outcome);

        using var cancel = new CancellationTokenSource();
        var canceled = session.ReceiveAsync(new(queue, WaitSeconds: 30), cancel.Token);
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled);
    }

    [Fact]
    public async Task Topic_scheduler_does_not_tick_without_pending_scheduled_messages()
    {
        var time = new CountingTimeProvider();
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
                {"Name":"events","Subscriptions":[{"Name":"all"}]}
            ]}]}}
            """), _ => { });
        using var host = new AmqpHost(FreePort(), store, timeProvider: time);
        host.Start();

        await Task.Delay(200);
        Assert.Equal(0, time.CallbackCount);
    }

    [Fact]
    public async Task Topic_scheduler_arms_and_publishes_the_earliest_scheduled_message()
    {
        var time = new CountingTimeProvider();
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
                {"Name":"events","Subscriptions":[{"Name":"all"}]}
            ]}]}}
            """), _ => { });
        var port = FreePort();
        using var host = new AmqpHost(port, store, timeProvider: time);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var reader = host.CreateManagementReader();
        var topic = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), ct)).Items).Id;
        await ((IMessageSender)reader).SendAsync(new SendRequest(topic, "scheduled"u8.ToArray(),
            ScheduledFor: DateTimeOffset.UtcNow.AddMilliseconds(150)), ct);

        await using var client = new ServiceBusClient(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = Wait } });
        await using var receiver = client.CreateReceiver("events", "all");
        var received = await receiver.ReceiveMessageAsync(Wait, ct);
        Assert.NotNull(received);
        Assert.Equal("scheduled", received.Body.ToString());
        Assert.True(time.CallbackCount > 0);
        await receiver.CompleteMessageAsync(received, ct);
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class CountingTimeProvider : TimeProvider
    {
        private int _callbacks;

        public int CallbackCount => Volatile.Read(ref _callbacks);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            new CountingTimer(base.CreateTimer(
                current =>
                {
                    Interlocked.Increment(ref _callbacks);
                    callback(current);
                }, state, dueTime, period));

        private sealed class CountingTimer(ITimer inner) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => inner.Change(dueTime, period);

            public void Dispose() => inner.Dispose();

            public ValueTask DisposeAsync() => inner.DisposeAsync();
        }
    }
}
