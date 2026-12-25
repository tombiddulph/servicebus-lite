using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class AmqpMessageStateTests
{
    private static readonly TimeSpan ReceiveTimeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task OfficialSdkReportsActiveDeferredAndScheduledMessageStates()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(options =>
        {
            options.InitialTime = DateTimeOffset.UtcNow;
        });
        await host.Administration.CreateQueueAsync("orders");

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        CancellationToken ct = timeout.Token;
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await using var receiveAndDeleteReceiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete,
        });

        await sender.SendMessageAsync(new ServiceBusMessage("active"), ct);
        ServiceBusReceivedMessage peekedActive = await receiver.PeekMessageAsync(cancellationToken: ct);
        Assert.NotNull(peekedActive);
        Assert.Equal("active", peekedActive.Body.ToString());
        Assert.Equal(ServiceBusMessageState.Active, peekedActive.State);

        ServiceBusReceivedMessage receivedActive = await receiver.ReceiveMessageAsync(ReceiveTimeout, ct);
        Assert.NotNull(receivedActive);
        Assert.Equal(ServiceBusMessageState.Active, receivedActive.State);

        ServiceBusReceivedMessage peekedLocked = await receiver.PeekMessageAsync(receivedActive.SequenceNumber, ct);
        Assert.NotNull(peekedLocked);
        Assert.Equal(receivedActive.SequenceNumber, peekedLocked.SequenceNumber);
        Assert.Equal(ServiceBusMessageState.Active, peekedLocked.State);

        await receiver.CompleteMessageAsync(receivedActive, ct);

        // Deferral + Peek + ReceiveDeferred (PeekLock)
        await sender.SendMessageAsync(new ServiceBusMessage("deferred-peek-lock"), ct);
        ServiceBusReceivedMessage toDeferLock = await receiver.ReceiveMessageAsync(ReceiveTimeout, ct);
        Assert.NotNull(toDeferLock);
        await receiver.DeferMessageAsync(toDeferLock, cancellationToken: ct);

        ServiceBusReceivedMessage peekedDeferred = await receiver.PeekMessageAsync(toDeferLock.SequenceNumber, ct);
        Assert.NotNull(peekedDeferred);
        Assert.Equal(toDeferLock.SequenceNumber, peekedDeferred.SequenceNumber);
        Assert.Equal(ServiceBusMessageState.Deferred, peekedDeferred.State);

        ServiceBusReceivedMessage deferredPeekLock = await receiver.ReceiveDeferredMessageAsync(toDeferLock.SequenceNumber, ct);
        Assert.NotNull(deferredPeekLock);
        Assert.Equal(ServiceBusMessageState.Deferred, deferredPeekLock.State);
        await receiver.CompleteMessageAsync(deferredPeekLock, ct);

        // Deferral + ReceiveDeferred (ReceiveAndDelete)
        await sender.SendMessageAsync(new ServiceBusMessage("deferred-rad"), ct);
        ServiceBusReceivedMessage toDeferRad = await receiver.ReceiveMessageAsync(ReceiveTimeout, ct);
        Assert.NotNull(toDeferRad);
        await receiver.DeferMessageAsync(toDeferRad, cancellationToken: ct);

        ServiceBusReceivedMessage deferredRad = await receiveAndDeleteReceiver.ReceiveDeferredMessageAsync(toDeferRad.SequenceNumber, ct);
        Assert.NotNull(deferredRad);
        Assert.Equal(ServiceBusMessageState.Deferred, deferredRad.State);

        // Scheduled + Peek + Receive once due
        long scheduledSeq = await sender.ScheduleMessageAsync(
            new ServiceBusMessage("scheduled"),
            host.UtcNow.AddHours(1),
            ct);

        ServiceBusReceivedMessage peekedScheduled = await receiver.PeekMessageAsync(scheduledSeq, ct);
        Assert.NotNull(peekedScheduled);
        Assert.Equal(scheduledSeq, peekedScheduled.SequenceNumber);
        Assert.Equal(ServiceBusMessageState.Scheduled, peekedScheduled.State);

        host.AdvanceTime(TimeSpan.FromHours(1));
        ServiceBusReceivedMessage receivedDue = await receiver.ReceiveMessageAsync(ReceiveTimeout, ct);
        Assert.NotNull(receivedDue);
        Assert.Equal(scheduledSeq, receivedDue.SequenceNumber);
        Assert.Equal(ServiceBusMessageState.Active, receivedDue.State);
        await receiver.CompleteMessageAsync(receivedDue, ct);
    }

    [Fact]
    public async Task OfficialSdkSessionDeferredMessagesReportDeferredState()
    {
        await using var host = await ServiceBusLiteHost.StartAsync();
        await host.Administration.CreateQueueAsync(new CreateQueueOptions("sessions")
        {
            RequiresSession = true,
        });

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        CancellationToken ct = timeout.Token;
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("sessions");
        await sender.SendMessageAsync(new ServiceBusMessage("s-peek-lock") { SessionId = "s1" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("s-rad") { SessionId = "s1" }, ct);

        await using ServiceBusSessionReceiver sessionReceiver =
            await client.AcceptSessionAsync("sessions", "s1", cancellationToken: ct);

        ServiceBusReceivedMessage first = await sessionReceiver.ReceiveMessageAsync(ReceiveTimeout, ct);
        Assert.NotNull(first);
        await sessionReceiver.DeferMessageAsync(first, cancellationToken: ct);

        ServiceBusReceivedMessage peeked = await sessionReceiver.PeekMessageAsync(first.SequenceNumber, ct);
        Assert.NotNull(peeked);
        Assert.Equal(ServiceBusMessageState.Deferred, peeked.State);

        ServiceBusReceivedMessage deferredLock = await sessionReceiver.ReceiveDeferredMessageAsync(first.SequenceNumber, ct);
        Assert.NotNull(deferredLock);
        Assert.Equal(ServiceBusMessageState.Deferred, deferredLock.State);
        await sessionReceiver.CompleteMessageAsync(deferredLock, ct);

        ServiceBusReceivedMessage second = await sessionReceiver.ReceiveMessageAsync(ReceiveTimeout, ct);
        Assert.NotNull(second);
        await sessionReceiver.DeferMessageAsync(second, cancellationToken: ct);
        await sessionReceiver.DisposeAsync();

        await using ServiceBusSessionReceiver sessionRadReceiver =
            await client.AcceptSessionAsync(
                "sessions",
                "s1",
                new ServiceBusSessionReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete },
                ct);

        ServiceBusReceivedMessage deferredRad = await sessionRadReceiver.ReceiveDeferredMessageAsync(second.SequenceNumber, ct);
        Assert.NotNull(deferredRad);
        Assert.Equal(ServiceBusMessageState.Deferred, deferredRad.State);
    }

    [Fact]
    public async Task OfficialSdkPeeksAllLiveStatesInAscendingSequenceOrder()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(options =>
        {
            options.InitialTime = DateTimeOffset.UtcNow;
        });
        await host.Administration.CreateQueueAsync("mixed");

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        CancellationToken ct = timeout.Token;
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("mixed");
        await using var receiver = client.CreateReceiver("mixed");

        await sender.SendMessageAsync(new ServiceBusMessage("deferred"), ct);
        await sender.SendMessageAsync(new ServiceBusMessage("locked"), ct);
        await sender.SendMessageAsync(new ServiceBusMessage("active"), ct);
        long scheduledSeq = await sender.ScheduleMessageAsync(
            new ServiceBusMessage("scheduled"),
            host.UtcNow.AddHours(1),
            ct);

        ServiceBusReceivedMessage first = await receiver.ReceiveMessageAsync(ReceiveTimeout, ct);
        Assert.NotNull(first);
        Assert.Equal("deferred", first.Body.ToString());
        await receiver.DeferMessageAsync(first, cancellationToken: ct);

        ServiceBusReceivedMessage second = await receiver.ReceiveMessageAsync(ReceiveTimeout, ct);
        Assert.NotNull(second);
        Assert.Equal("locked", second.Body.ToString());

        IReadOnlyList<ServiceBusReceivedMessage> peeked = await receiver.PeekMessagesAsync(10, cancellationToken: ct);
        Assert.Equal(4, peeked.Count);
        Assert.Equal(["deferred", "locked", "active", "scheduled"], peeked.Select(m => m.Body.ToString()));
        Assert.Equal(
            [
                ServiceBusMessageState.Deferred,
                ServiceBusMessageState.Active,
                ServiceBusMessageState.Active,
                ServiceBusMessageState.Scheduled,
            ],
            peeked.Select(m => m.State));
        Assert.Equal(scheduledSeq, peeked[3].SequenceNumber);

        await receiver.CompleteMessageAsync(second, ct);
    }
}
