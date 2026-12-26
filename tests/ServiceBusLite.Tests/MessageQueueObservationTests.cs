using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class MessageQueueObservationTests
{
    [Fact]
    public void Oldest_active_enqueued_time_tracks_earliest_active_message_across_schedules_and_lifecycle()
    {
        var start = new DateTimeOffset(2026, 6, 1, 10, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(start);
        using var queue = new MessageQueue("labels", timeProvider: clock);

        Assert.Null(queue.OldestActiveEnqueuedAtUtc);
        Assert.Null(queue.LastSettledAtUtc);

        // Schedule seq 1 for +5m, then enqueue seq 2 at +1m so seq 2 has an earlier EnqueuedTime.
        queue.Schedule(new Message { MessageId = "scheduled", Payload = "s"u8.ToArray() }, start.AddMinutes(5));
        Assert.Null(queue.OldestActiveEnqueuedAtUtc);

        clock.Advance(TimeSpan.FromMinutes(1));
        var activeAt = clock.GetUtcNow();
        queue.Enqueue(new Message { MessageId = "first-active", Payload = "a"u8.ToArray() });
        Assert.Equal(activeAt, queue.OldestActiveEnqueuedAtUtc);

        clock.Advance(TimeSpan.FromMinutes(2));
        var secondAt = clock.GetUtcNow();
        queue.Enqueue(new Message { MessageId = "second-active", Payload = "b"u8.ToArray() });
        Assert.Equal(activeAt, queue.OldestActiveEnqueuedAtUtc);

        // Advance past scheduled activation (+5m total). Seq 1 is now active with EnqueuedTime = start + 5m,
        // while seq 2 is still older (start + 1m).
        clock.Advance(TimeSpan.FromMinutes(3));
        Assert.Equal(3, queue.Count);
        Assert.Equal(activeAt, queue.OldestActiveEnqueuedAtUtc);

        // Observing OldestActiveEnqueuedAtUtc and LastSettledAtUtc does not consume or alter messages.
        Assert.Equal(3, queue.Count);
        Assert.Null(queue.LastSettledAtUtc);

        // Receive seq 1 (scheduled, lowest sequence) -> seq 2 is still oldest active.
        var firstDelivered = queue.Receive(ReceiveMode.PeekLock);
        Assert.NotNull(firstDelivered);
        Assert.Equal("scheduled", firstDelivered.MessageId);
        Assert.Equal(activeAt, queue.OldestActiveEnqueuedAtUtc);

        // Receive seq 2 (first-active) -> seq 3 (secondAt) becomes oldest active.
        var secondDelivered = queue.Receive(ReceiveMode.PeekLock);
        Assert.NotNull(secondDelivered);
        Assert.Equal("first-active", secondDelivered.MessageId);
        Assert.Equal(secondAt, queue.OldestActiveEnqueuedAtUtc);

        // Abandon seq 2 -> returns to active, restoring activeAt as oldest active.
        clock.Advance(TimeSpan.FromSeconds(10));
        var abandonedAt = clock.GetUtcNow();
        Assert.Equal(SettlementResult.Success, queue.Abandon(secondDelivered.LockToken!));
        Assert.Equal(activeAt, queue.OldestActiveEnqueuedAtUtc);
        Assert.Equal(abandonedAt, queue.LastSettledAtUtc);

        // Complete seq 1 and receive-and-delete remaining messages -> oldest active becomes null.
        clock.Advance(TimeSpan.FromSeconds(5));
        var completedAt = clock.GetUtcNow();
        Assert.Equal(SettlementResult.Success, queue.Complete(firstDelivered.LockToken!));
        Assert.Equal(completedAt, queue.LastSettledAtUtc);

        clock.Advance(TimeSpan.FromSeconds(5));
        var rAndDAt = clock.GetUtcNow();
        Assert.NotNull(queue.Receive(ReceiveMode.ReceiveAndDelete));
        Assert.NotNull(queue.Receive(ReceiveMode.ReceiveAndDelete));
        Assert.Null(queue.OldestActiveEnqueuedAtUtc);
        Assert.Equal(rAndDAt, queue.LastSettledAtUtc);
    }

    [Fact]
    public void Last_settlement_updates_on_client_settlements_but_not_on_lock_expiry_release_lock_or_dlq_settlement()
    {
        var start = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(start);
        using var queue = new MessageQueue("labels", new QueueOptions
        {
            LockDuration = TimeSpan.FromSeconds(30),
            MaxDeliveryCount = 10
        }, timeProvider: clock);

        queue.Enqueue(new Message { MessageId = "m1", Payload = "1"u8.ToArray() });
        queue.Enqueue(new Message { MessageId = "m2", Payload = "2"u8.ToArray() });
        queue.Enqueue(new Message { MessageId = "m3", Payload = "3"u8.ToArray() });

        // Lock expiry does NOT record a receiver settlement.
        var expiredDelivery = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.NotNull(expiredDelivery.LockToken);
        clock.Advance(TimeSpan.FromSeconds(31));
        Assert.Equal(3, queue.Count);
        Assert.Null(queue.LastSettledAtUtc);

        // Internal ReleaseLock (e.g. receiver disconnect without settling) does NOT record a settlement.
        var releasedDelivery = queue.Receive(ReceiveMode.PeekLock)!;
        clock.Advance(TimeSpan.FromSeconds(5));
        Assert.Equal(SettlementResult.Success, queue.ReleaseLock(releasedDelivery.LockToken!));
        Assert.Null(queue.LastSettledAtUtc);

        // Defer updates LastSettledAtUtc.
        var deferredDelivery = queue.Receive(ReceiveMode.PeekLock)!;
        clock.Advance(TimeSpan.FromSeconds(5));
        var deferredAt = clock.GetUtcNow();
        Assert.Equal(SettlementResult.Success, queue.Defer(deferredDelivery.LockToken!));
        Assert.Equal(deferredAt, queue.LastSettledAtUtc);

        // DeadLetter updates LastSettledAtUtc on the main queue.
        var deadLetteredDelivery = queue.Receive(ReceiveMode.PeekLock)!;
        clock.Advance(TimeSpan.FromSeconds(5));
        var deadLetteredAt = clock.GetUtcNow();
        Assert.Equal(SettlementResult.Success, queue.DeadLetter(deadLetteredDelivery.LockToken!, "BadLabel"));
        Assert.Equal(deadLetteredAt, queue.LastSettledAtUtc);

        // Settling on the DLQ updates the DLQ's settlement time, NOT the main queue's.
        var dlqMsg = queue.DeadLetterQueue.Receive(ReceiveMode.PeekLock)!;
        clock.Advance(TimeSpan.FromSeconds(15));
        var dlqSettledAt = clock.GetUtcNow();
        Assert.Equal(SettlementResult.Success, queue.DeadLetterQueue.Complete(dlqMsg.LockToken!));
        Assert.Equal(dlqSettledAt, queue.DeadLetterQueue.LastSettledAtUtc);
        Assert.Equal(deadLetteredAt, queue.LastSettledAtUtc);

        // Failed settlement (unknown token) does NOT update LastSettledAtUtc.
        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.Equal(SettlementResult.LockLost, queue.Complete("missing-token"));
        Assert.Equal(deadLetteredAt, queue.LastSettledAtUtc);

        // RetrieveDeferred with ReceiveAndDelete updates LastSettledAtUtc.
        clock.Advance(TimeSpan.FromSeconds(10));
        var deferredRemovedAt = clock.GetUtcNow();
        var retrieved = queue.RetrieveDeferred(deferredDelivery.SequenceNumber, ReceiveMode.ReceiveAndDelete);
        Assert.NotNull(retrieved);
        Assert.Equal(deferredRemovedAt, queue.LastSettledAtUtc);
    }
}
