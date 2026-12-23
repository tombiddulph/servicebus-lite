using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class SchedulerSnapshotTests
{
    [Fact]
    public void SnapshotDistinguishesNoScheduleFromMinAndMaxDeadlines()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", timeProvider: clock);

        var (hasScheduled, nextDue) = queue.GetScheduledState();
        Assert.False(hasScheduled);
        Assert.Equal(new DateTimeOffset(DateTimeOffset.MaxValue.UtcTicks, TimeSpan.Zero), nextDue);

        var maximum = queue.Schedule(MessageHelpers.New("max"), DateTimeOffset.MaxValue);
        (hasScheduled, nextDue) = queue.GetScheduledState();
        Assert.True(hasScheduled);
        Assert.Equal(new DateTimeOffset(DateTimeOffset.MaxValue.UtcTicks, TimeSpan.Zero), nextDue);
        Assert.True(queue.CancelScheduled(maximum));

        (hasScheduled, nextDue) = queue.GetScheduledState();
        Assert.False(hasScheduled);
        Assert.Equal(new DateTimeOffset(DateTimeOffset.MaxValue.UtcTicks, TimeSpan.Zero), nextDue);

        _ = queue.Schedule(MessageHelpers.New("min"), DateTimeOffset.MinValue);
        (hasScheduled, nextDue) = queue.GetScheduledState();
        Assert.True(hasScheduled);
        Assert.Equal(DateTimeOffset.MinValue, nextDue);
    }

    [Fact]
    public void OrdinaryTrackAddAndNoDueProcessingPreserveScheduledSnapshot()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders",
            new QueueOptions { LockDuration = TimeSpan.FromSeconds(5) }, clock);
        var scheduledFor = clock.GetUtcNow() + TimeSpan.FromHours(1);
        queue.Schedule(MessageHelpers.New("later"), scheduledFor);
        var expected = (HasScheduled: true, NextDue: scheduledFor);
        Assert.Equal(expected, queue.GetScheduledState());

        queue.Enqueue(MessageHelpers.New("active"));
        Assert.Equal(expected, queue.GetScheduledState());
        Assert.Equal(1, queue.Count);
        Assert.Equal(expected, queue.GetScheduledState());

        Assert.NotNull(queue.Receive(ReceiveMode.PeekLock));
        Assert.Equal(expected, queue.GetScheduledState());

        clock.Advance(TimeSpan.FromSeconds(5));
        queue.ProcessTimeChange();
        Assert.Equal(expected, queue.GetScheduledState());

        var redelivered = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(2, redelivered.DeliveryCount);
        Assert.Equal(SettlementResult.Success, queue.Complete(redelivered.LockToken!));
        Assert.Equal(expected, queue.GetScheduledState());
    }

    [Fact]
    public void DueScheduledActivationStillRefreshesTheSnapshot()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", timeProvider: clock);
        var scheduledFor = clock.GetUtcNow() + TimeSpan.FromSeconds(5);
        queue.Schedule(MessageHelpers.New("due"), scheduledFor);
        Assert.Equal((true, scheduledFor), queue.GetScheduledState());

        clock.Advance(TimeSpan.FromSeconds(5));
        Assert.Equal(1, queue.Count);
        Assert.Equal((false, new DateTimeOffset(DateTimeOffset.MaxValue.UtcTicks, TimeSpan.Zero)),
            queue.GetScheduledState());
        Assert.Equal("due", queue.Receive(ReceiveMode.ReceiveAndDelete)!.MessageId);
    }
}
