using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Native.Clock;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class AmqpQueueManagementTests
{
    [Fact]
    public async Task OfficialSdkPeeksSchedulesAndCancelsMessages()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
        await sender.SendMessageAsync(new ServiceBusMessage("peeked"), ct);
        await sender.SendMessageAsync(new ServiceBusMessage("next"), ct);
        var peeked = await receiver.PeekMessageAsync(cancellationToken: ct);
        Assert.NotNull(peeked);
        Assert.Equal("peeked", peeked.Body.ToString());
        Assert.True(peeked.SequenceNumber > 0);
        var next = await receiver.PeekMessageAsync(peeked.SequenceNumber + 1, ct);
        Assert.NotNull(next);
        Assert.Equal("next", next.Body.ToString());
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);
        Assert.Equal(peeked.SequenceNumber, received.SequenceNumber);
        await receiver.CompleteMessageAsync(received, ct);
        received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);
        await receiver.CompleteMessageAsync(received, ct);

        var due = DateTimeOffset.UtcNow.AddSeconds(5);
        var canceled = await sender.ScheduleMessageAsync(new ServiceBusMessage("canceled"), due, ct);
        await sender.CancelScheduledMessageAsync(canceled, ct);
        var scheduled = await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled"), due, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("scheduled by send") { ScheduledEnqueueTime = due }, ct);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(200), ct));
        received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(8), ct);
        Assert.NotNull(received);
        Assert.Equal("scheduled", received.Body.ToString());
        Assert.Equal(scheduled, received.SequenceNumber);
        await receiver.CompleteMessageAsync(received, ct);
        received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);
        Assert.Equal("scheduled by send", received.Body.ToString());
        await receiver.CompleteMessageAsync(received, ct);
    }

    [Fact]
    public async Task OfficialSdkPastAndDefaultScheduledEnqueueTimesArriveAsActiveMessages()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        await sender.SendMessageAsync(new ServiceBusMessage("default") { ScheduledEnqueueTime = default }, ct);
        await sender.SendMessageAsync(
            new ServiceBusMessage("past") { ScheduledEnqueueTime = DateTimeOffset.UtcNow.AddHours(-2) }, ct);

        var first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(first);
        Assert.Equal("default", first.Body.ToString());
        await receiver.CompleteMessageAsync(first, ct);

        var second = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(second);
        Assert.Equal("past", second.Body.ToString());
        await receiver.CompleteMessageAsync(second, ct);

        long scheduled = await sender.ScheduleMessageAsync(
            new ServiceBusMessage("scheduled-past"), DateTimeOffset.UtcNow.AddHours(-2), ct);
        Assert.True(scheduled > 0);
        var third = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(third);
        Assert.Equal("scheduled-past", third.Body.ToString());
        Assert.Equal(scheduled, third.SequenceNumber);
        await receiver.CompleteMessageAsync(third, ct);
    }

    [Fact]
    public async Task OfficialSdkRenewsAMessageLock()
    {
        var port = GetFreeLoopbackPort();
        var clock = new ManualBrokerClock(DateTimeOffset.UtcNow);
        using var host = new AmqpHost(port, timeProvider: clock);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        await sender.SendMessageAsync(new ServiceBusMessage("locked"), ct);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);
        var oldExpiration = received.LockedUntil;
        clock.Advance(TimeSpan.FromSeconds(2));
        await receiver.RenewMessageLockAsync(received, ct);
        Assert.True(received.LockedUntil > oldExpiration);
        await receiver.CompleteMessageAsync(received, ct);
    }

    private static ServiceBusClient CreateClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
