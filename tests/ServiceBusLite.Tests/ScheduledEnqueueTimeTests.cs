using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

/// <summary>
/// Regression coverage for issue 76: a scheduled enqueue time at or before now must not
/// compute expiry from the elapsed deadline and must activate immediately.
/// </summary>
public sealed class ScheduledEnqueueTimeTests
{
    private static readonly DateTimeOffset Origin = new(2026, 3, 2, 12, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Ttl = TimeSpan.FromHours(1);

    private static MessageQueue NewQueue(FakeTimeProvider clock) =>
        new("test", new QueueOptions { DefaultTimeToLive = Ttl }, clock);

    [Fact]
    public void EnqueueBatch_past_schedule_activates_immediately_without_expiring()
    {
        var clock = new FakeTimeProvider(Origin);
        using var queue = NewQueue(clock);

        long[] sequences = MessageQueue.EnqueueBatch(
            [(queue, MessageHelpers.New("past"), clock.GetUtcNow().AddHours(-2))]);

        Assert.True(sequences[0] > 0);
        QueueSnapshot snapshot = queue.Inspect();
        Assert.Equal(1, snapshot.Counts.Active);
        Assert.Equal(0, snapshot.Counts.Scheduled);
        MessageSnapshot only = Assert.Single(snapshot.Messages);
        Assert.Equal(MessageState.Active, only.State);
        Assert.Equal(clock.GetUtcNow(), only.EnqueuedTime);
        Assert.Null(only.ScheduledFor);
        Assert.Equal(clock.GetUtcNow() + Ttl, only.ExpiresAt);

        ReceivedMessage received = queue.Receive(ReceiveMode.ReceiveAndDelete)!;
        Assert.Equal("past", received.MessageId);
        Assert.Equal(0, queue.Count);
    }

    [Fact]
    public void EnqueueBatch_min_value_schedule_activates_immediately_without_expiring()
    {
        var clock = new FakeTimeProvider(Origin);
        using var queue = NewQueue(clock);

        long[] sequences = MessageQueue.EnqueueBatch(
            [(queue, MessageHelpers.New("default"), DateTimeOffset.MinValue)]);

        Assert.True(sequences[0] > 0);
        MessageSnapshot only = Assert.Single(queue.Inspect().Messages);
        Assert.Equal(MessageState.Active, only.State);
        Assert.Equal(clock.GetUtcNow(), only.EnqueuedTime);
        Assert.Null(only.ScheduledFor);
        Assert.Equal(clock.GetUtcNow() + Ttl, only.ExpiresAt);
        Assert.Equal("default", queue.Receive(ReceiveMode.ReceiveAndDelete)!.MessageId);
    }

    [Fact]
    public void EnqueueBatch_future_schedule_stays_scheduled_and_activates_at_due_time()
    {
        var clock = new FakeTimeProvider(Origin);
        using var queue = NewQueue(clock);
        DateTimeOffset due = clock.GetUtcNow().AddMinutes(5);

        long[] sequences = MessageQueue.EnqueueBatch([(queue, MessageHelpers.New("future"), due)]);

        Assert.True(sequences[0] > 0);
        MessageSnapshot only = Assert.Single(queue.Inspect(MessageState.Scheduled).Messages);
        Assert.Equal(due, only.ScheduledFor);
        Assert.Equal(due, only.EnqueuedTime);
        Assert.Equal(due + Ttl, only.ExpiresAt);
        Assert.Equal(0, queue.Count);
        Assert.Null(queue.Receive(ReceiveMode.ReceiveAndDelete));

        clock.Advance(TimeSpan.FromMinutes(5));
        Assert.Equal("future", queue.Receive(ReceiveMode.ReceiveAndDelete)!.MessageId);
    }

    [Fact]
    public void Schedule_past_time_clamps_enqueue_time_and_does_not_expire()
    {
        var clock = new FakeTimeProvider(Origin);
        using var queue = NewQueue(clock);

        long sequence = queue.Schedule(
            MessageHelpers.New("scheduled", ttl: Ttl), clock.GetUtcNow().AddHours(-2));

        Assert.True(sequence > 0);
        MessageSnapshot only = Assert.Single(queue.Inspect().Messages);
        Assert.Equal(clock.GetUtcNow(), only.EnqueuedTime);
        Assert.Equal(clock.GetUtcNow() + Ttl, only.ExpiresAt);
        Assert.Equal("scheduled", queue.Receive(ReceiveMode.ReceiveAndDelete)!.MessageId);
    }

    [Fact]
    public void Schedule_future_time_is_preserved()
    {
        var clock = new FakeTimeProvider(Origin);
        using var queue = NewQueue(clock);
        DateTimeOffset due = clock.GetUtcNow().AddMinutes(5);

        long sequence = queue.Schedule(MessageHelpers.New("later"), due);

        MessageSnapshot only = Assert.Single(queue.Inspect(MessageState.Scheduled).Messages);
        Assert.Equal(due, only.ScheduledFor);
        Assert.Null(queue.Receive(ReceiveMode.ReceiveAndDelete));

        clock.Advance(TimeSpan.FromMinutes(5));
        Assert.Equal(sequence, queue.Receive(ReceiveMode.ReceiveAndDelete)!.SequenceNumber);
    }

    [Fact]
    public void EffectiveSchedule_ignores_past_and_default_but_keeps_future()
    {
        DateTimeOffset now = Origin;
        Assert.Null(MessageQueue.EffectiveSchedule(null, now));
        Assert.Null(MessageQueue.EffectiveSchedule(DateTimeOffset.MinValue, now));
        Assert.Null(MessageQueue.EffectiveSchedule(now, now));
        Assert.Null(MessageQueue.EffectiveSchedule(now.AddTicks(-1), now));
        Assert.Equal(now.AddTicks(1), MessageQueue.EffectiveSchedule(now.AddTicks(1), now));
    }
}
