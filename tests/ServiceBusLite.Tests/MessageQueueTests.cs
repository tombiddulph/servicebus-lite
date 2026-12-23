using System.Collections.Concurrent;
using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public class MessageQueueTests
{
    private static MessageQueue NewQueue(FakeTimeProvider clock, QueueOptions? options = null) =>
        new("test", options, clock);

    // ---- Receive modes ----

    [Fact]
    public void ReceiveAndDelete_RemovesAndReturnsInOrder()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        var a = q.Enqueue(MessageHelpers.New("a"));
        var b = q.Enqueue(MessageHelpers.New("b"));

        var first = q.Receive(ReceiveMode.ReceiveAndDelete);
        var second = q.Receive(ReceiveMode.ReceiveAndDelete);

        Assert.Equal(a, first!.SequenceNumber);
        Assert.Equal(b, second!.SequenceNumber);
        Assert.Null(first.LockToken);
        Assert.Null(q.Receive(ReceiveMode.ReceiveAndDelete));
        Assert.Equal(0, q.Count);
    }

    [Fact]
    public void PeekLock_IssuesExclusiveTokenAndDeadline()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock, new QueueOptions { LockDuration = TimeSpan.FromSeconds(30) });
        q.Enqueue(MessageHelpers.New());

        var msg = q.Receive(ReceiveMode.PeekLock);

        Assert.NotNull(msg!.LockToken);
        Assert.NotNull(msg.LockedUntil);
        Assert.Equal(clock.GetUtcNow() + TimeSpan.FromSeconds(30), msg.LockedUntil);
        Assert.Equal(MessageState.Locked, msg.State);
        Assert.Equal(1, msg.DeliveryCount);
        Assert.Equal(0, q.Count); // locked, so not active
    }

    [Fact]
    public void Peek_ReadsWithoutLockingOrRemoving()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        q.Enqueue(MessageHelpers.New("a"));
        q.Enqueue(MessageHelpers.New("b"));

        var peeked = q.Peek(10);

        Assert.Equal(2, peeked.Count);
        Assert.Null(peeked[0].LockToken);
        Assert.Equal(2, q.Count); // still both active
    }

    // ---- Settlement ----

    [Fact]
    public void Complete_RemovesMessageAndRejectsForeignToken()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        q.Enqueue(MessageHelpers.New());
        var msg = q.Receive(ReceiveMode.PeekLock)!;

        Assert.Equal(SettlementResult.Success, q.Complete(msg.LockToken!));
        Assert.Equal(0, q.Count);

        // reused token has no effect
        Assert.Equal(SettlementResult.LockLost, q.Complete(msg.LockToken!));
    }

    [Fact]
    public void Abandon_ReturnsMessageAndIncrementsDeliveryCount()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        q.Enqueue(MessageHelpers.New());
        var msg = q.Receive(ReceiveMode.PeekLock)!;

        Assert.Equal(SettlementResult.Success, q.Abandon(msg.LockToken!));

        var again = q.Receive(ReceiveMode.PeekLock);
        Assert.NotNull(again);
        Assert.Equal(2, again!.DeliveryCount);
    }

    [Fact]
    public void RenewLock_ExtendsOnlyUnexpiredLock()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock, new QueueOptions { LockDuration = TimeSpan.FromSeconds(10) });
        q.Enqueue(MessageHelpers.New());
        var msg = q.Receive(ReceiveMode.PeekLock)!;

        clock.Advance(TimeSpan.FromSeconds(5));
        var renewed = q.RenewLock(msg.LockToken!);

        Assert.NotNull(renewed);
        Assert.Equal(clock.GetUtcNow() + TimeSpan.FromSeconds(10), renewed);
        Assert.Equal(SettlementResult.Success, q.Complete(msg.LockToken!));
    }

    [Fact]
    public void Defer_HidesMessageUntilRetrieved()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        var seq = q.Enqueue(MessageHelpers.New());
        var msg = q.Receive(ReceiveMode.PeekLock)!;

        Assert.Equal(SettlementResult.Success, q.Defer(msg.LockToken!));
        Assert.Null(q.Receive(ReceiveMode.ReceiveAndDelete)); // deferred is invisible

        var retrieved = q.RetrieveDeferred(seq, ReceiveMode.ReceiveAndDelete);
        Assert.NotNull(retrieved);
        Assert.Equal(seq, retrieved!.SequenceNumber);
        Assert.Equal(0, q.Count);
    }

    [Fact]
    public void RetrieveDeferred_PeekLockLocksAgain()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        var seq = q.Enqueue(MessageHelpers.New());
        var msg = q.Receive(ReceiveMode.PeekLock)!;
        q.Defer(msg.LockToken!);

        var retrieved = q.RetrieveDeferred(seq, ReceiveMode.PeekLock);
        Assert.NotNull(retrieved!.LockToken);
        Assert.Equal(SettlementResult.Success, q.Complete(retrieved.LockToken!));
        Assert.Equal(0, q.Count);
    }

    [Fact]
    public void RetrieveDeferredBatch_WithMissingSequenceLeavesAllMessagesDeferred()
    {
        var q = NewQueue(new FakeTimeProvider(DateTimeOffset.UtcNow));
        var first = q.Enqueue(MessageHelpers.New("first"));
        var second = q.Enqueue(MessageHelpers.New("second"));
        q.Defer(q.Receive(ReceiveMode.PeekLock)!.LockToken!);
        q.Defer(q.Receive(ReceiveMode.PeekLock)!.LockToken!);

        Assert.Throws<ArgumentException>(() => q.RetrieveDeferred([first, first], ReceiveMode.PeekLock));
        Assert.Empty(q.RetrieveDeferred([first, long.MaxValue], ReceiveMode.PeekLock));
        var received = q.RetrieveDeferred([second, first], ReceiveMode.PeekLock);

        Assert.Equal([second, first], received.Select(message => message.SequenceNumber));
    }

    [Fact]
    public void RetrieveDeferredBatch_DeadLettersAnExhaustedMessageWithoutLockingItsPeer()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var q = NewQueue(clock, new QueueOptions { MaxDeliveryCount = 2 });
        var exhausted = q.Enqueue(MessageHelpers.New());
        Assert.Equal(SettlementResult.Success, q.Abandon(q.Receive(ReceiveMode.PeekLock)!.LockToken!));
        Assert.Equal(SettlementResult.Success, q.Defer(q.Receive(ReceiveMode.PeekLock)!.LockToken!));
        var peer = q.Enqueue(MessageHelpers.New());
        Assert.Equal(SettlementResult.Success, q.Defer(q.Receive(ReceiveMode.PeekLock)!.LockToken!));

        Assert.Empty(q.RetrieveDeferred([peer, exhausted], ReceiveMode.PeekLock));
        Assert.Equal("MaxDeliveryCountExceeded", q.DeadLetterQueue.Receive(ReceiveMode.ReceiveAndDelete)?.DeadLetterReason);
        Assert.NotNull(q.RetrieveDeferred(peer, ReceiveMode.PeekLock));
    }

    // ---- Dead-letter ----

    [Fact]
    public void DeadLetter_MovesToDlqWithReason()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        q.Enqueue(MessageHelpers.New());
        var msg = q.Receive(ReceiveMode.PeekLock)!;

        Assert.Equal(SettlementResult.Success, q.DeadLetter(msg.LockToken!, "poison", "bad body"));
        Assert.Equal(0, q.Count);
        Assert.Equal(1, q.DeadLetterQueue.Count);

        var dlqMsg = q.DeadLetterQueue.Receive(ReceiveMode.ReceiveAndDelete);
        Assert.Equal("poison", dlqMsg!.DeadLetterReason);
        Assert.Equal("bad body", dlqMsg.DeadLetterDescription);
    }

    [Fact]
    public void Abandon_DeadLettersAtMaxDeliveryCount()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock, new QueueOptions { MaxDeliveryCount = 2 });
        q.Enqueue(MessageHelpers.New());

        // The message is dead-lettered as soon as the second delivery is abandoned.
        var first = q.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(1, first.DeliveryCount);
        Assert.Equal(SettlementResult.Success, q.Abandon(first.LockToken!));

        var second = q.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(2, second.DeliveryCount);
        Assert.Equal(SettlementResult.Success, q.Abandon(second.LockToken!));

        Assert.Null(q.Receive(ReceiveMode.PeekLock));
        Assert.Equal(0, q.Count);
        Assert.Equal(1, q.DeadLetterQueue.Count);
    }

    [Fact]
    public void DeadLetter_OnDlqIsRejected()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        q.Enqueue(MessageHelpers.New());
        var msg = q.Receive(ReceiveMode.PeekLock)!;
        q.DeadLetter(msg.LockToken!, "x");

        var dlqMsg = q.DeadLetterQueue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.InvalidState, q.DeadLetterQueue.DeadLetter(dlqMsg.LockToken!, "again"));
    }

    // ---- Scheduled ----

    [Fact]
    public void ScheduledMessage_ActivatesOnceAtDueTime()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        var due = clock.GetUtcNow() + TimeSpan.FromMinutes(5);
        var seq = q.Schedule(MessageHelpers.New(), due);

        Assert.Null(q.Receive(ReceiveMode.ReceiveAndDelete)); // not yet due
        clock.Advance(TimeSpan.FromMinutes(5));
        Assert.Equal(seq, q.Receive(ReceiveMode.ReceiveAndDelete)!.SequenceNumber);
        Assert.Equal(0, q.Count);
    }

    [Fact]
    public void CancelScheduled_RemovesOnlyPendingMessage()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        var seq = q.Schedule(MessageHelpers.New(), clock.GetUtcNow() + TimeSpan.FromMinutes(5));

        Assert.True(q.CancelScheduled(seq));
        Assert.Null(q.Receive(ReceiveMode.ReceiveAndDelete));

        // already-activated scheduled message cannot be cancelled
        var seq2 = q.Schedule(MessageHelpers.New(), clock.GetUtcNow() + TimeSpan.FromMinutes(1));
        clock.Advance(TimeSpan.FromMinutes(2));
        Assert.Equal(1, q.Count); // Count activates the due scheduled message
        Assert.False(q.CancelScheduled(seq2));
    }

    [Fact]
    public void Peek_ActivatesDueScheduleAndCancellationLosesAtDueTime()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        var canceled = q.Schedule(MessageHelpers.New(), clock.GetUtcNow() + TimeSpan.FromMinutes(1));
        clock.Advance(TimeSpan.FromMinutes(1));

        Assert.False(q.CancelScheduled(canceled));

        var peekQueue = NewQueue(clock);
        var peekedSeq = peekQueue.Schedule(MessageHelpers.New(), clock.GetUtcNow());
        Assert.Equal(peekedSeq, Assert.Single(peekQueue.Peek()).SequenceNumber);
    }

    // ---- Expiry ----

    [Fact]
    public void Ttl_ExpiresAtExactBoundary()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        q.Enqueue(MessageHelpers.New(ttl: TimeSpan.FromSeconds(30)));

        clock.Advance(TimeSpan.FromSeconds(30) - TimeSpan.FromMilliseconds(1));
        Assert.Equal(1, q.Count); // just before: still alive

        clock.Advance(TimeSpan.FromMilliseconds(1));
        Assert.Equal(0, q.Count); // exactly at: gone
    }

    [Fact]
    public void Ttl_DeadLettersWhenConfigured()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock, new QueueOptions { DeadLetterOnExpiration = true });
        q.Enqueue(MessageHelpers.New(ttl: TimeSpan.FromSeconds(10)));

        clock.Advance(TimeSpan.FromSeconds(10));

        Assert.Equal(0, q.Count);
        Assert.Equal(1, q.DeadLetterQueue.Count);
    }

    [Fact]
    public void Ttl_DoesNotExpireWhileLockIsValidAndCompleteStillWorks()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        q.Enqueue(MessageHelpers.New(ttl: TimeSpan.FromSeconds(10)));
        var msg = q.Receive(ReceiveMode.PeekLock)!;

        clock.Advance(TimeSpan.FromSeconds(10));

        Assert.Equal(SettlementResult.Success, q.Complete(msg.LockToken!));
        Assert.Equal(0, q.Count);
    }

    [Fact]
    public void Ttl_IsAppliedWhenAnExpiredMessageIsReleased()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock, new QueueOptions { DeadLetterOnExpiration = true });
        q.Enqueue(MessageHelpers.New(ttl: TimeSpan.FromSeconds(10)));
        var msg = q.Receive(ReceiveMode.PeekLock)!;
        clock.Advance(TimeSpan.FromSeconds(10));

        Assert.Equal(SettlementResult.Success, q.Abandon(msg.LockToken!));
        Assert.Equal(0, q.Count);
        Assert.Equal(1, q.DeadLetterQueue.Count);
    }

    [Fact]
    public void Ttl_QueueDefaultIsCeilingAndDeadLetterMessagesNeverExpire()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock, new QueueOptions
        {
            DefaultTimeToLive = TimeSpan.FromSeconds(10),
            DeadLetterOnExpiration = true,
        });
        q.Enqueue(MessageHelpers.New(ttl: TimeSpan.FromSeconds(30)));
        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.Equal(1, q.DeadLetterQueue.Count); // the shorter entity TTL wins over the message TTL
        Assert.Equal(0, q.Count);

        var q2 = NewQueue(clock);
        q2.Enqueue(MessageHelpers.New(ttl: TimeSpan.FromSeconds(1)));
        var locked = q2.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, q2.DeadLetter(locked.LockToken!, "manual"));
        Assert.Null(q2.DeadLetterQueue.Peek().Single().ExpiresAt);
        clock.Advance(TimeSpan.FromMinutes(1));
        Assert.Equal(1, q2.DeadLetterQueue.Count);
    }

    [Fact]
    public void LockExpiry_AtMaxDeliveryCountDeadLettersImmediately()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock, new QueueOptions
        {
            MaxDeliveryCount = 1,
            LockDuration = TimeSpan.FromSeconds(1),
        });
        q.Enqueue(MessageHelpers.New());
        q.Receive(ReceiveMode.PeekLock);
        clock.Advance(TimeSpan.FromSeconds(1));

        Assert.Null(q.Receive(ReceiveMode.PeekLock));
        Assert.Equal(1, q.DeadLetterQueue.Count);
    }

    [Fact]
    public void DeadLetterQueueObservationProcessesParentDueWorkWithoutNesting()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock, new QueueOptions
        {
            DefaultTimeToLive = TimeSpan.FromSeconds(1),
            DeadLetterOnExpiration = true,
        });
        q.Enqueue(MessageHelpers.New());
        var dlq = q.DeadLetterQueue;
        clock.Advance(TimeSpan.FromSeconds(1));

        Assert.Equal(1, dlq.Count);
        Assert.Throws<InvalidOperationException>(() => _ = dlq.DeadLetterQueue);
    }

    [Fact]
    public void EnqueueAndReceive_SnapshotPayloadAndProperties()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        var payload = new byte[] { 1 };
        var propertyBytes = new byte[] { 4 };
        var properties = new Dictionary<string, object?>
        {
            ["key"] = "original",
            ["bytes"] = propertyBytes,
        };
        var message = new Message { Payload = payload, UserProperties = properties };
        q.Enqueue(message);
        q.Enqueue(message);

        payload[0] = 2;
        propertyBytes[0] = 5;
        properties["key"] = "changed";
        var first = q.Receive(ReceiveMode.ReceiveAndDelete)!;
        first.Payload[0] = 3;
        ((Dictionary<string, object?>)first.UserProperties)["key"] = "output";
        ((byte[])first.UserProperties["bytes"]!)[0] = 6;
        var second = q.Receive(ReceiveMode.ReceiveAndDelete)!;

        Assert.Equal(1, second.Payload[0]);
        Assert.Equal("original", second.UserProperties["key"]);
        Assert.Equal(4, ((byte[])second.UserProperties["bytes"]!)[0]);
    }

    [Fact]
    public void Peek_and_deferred_payloads_are_isolated_from_callers()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var q = NewQueue(clock);
        byte[] original = [1, 2, 3];
        var payload = original.ToArray();
        var sequence = q.Enqueue(new Message { Payload = payload });

        var peeked = Assert.Single(q.Peek());
        peeked.Payload[0] = 9;
        Assert.Equal(original, Assert.Single(q.Peek()).Payload);

        var locked = q.Receive(ReceiveMode.PeekLock)!;
        locked.Payload[0] = 8;
        Assert.Equal(SettlementResult.Success, q.Abandon(locked.LockToken!));
        Assert.Equal(original, Assert.Single(q.Peek()).Payload);

        var deferred = q.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(sequence, deferred.SequenceNumber);
        Assert.Equal(SettlementResult.Success, q.Defer(deferred.LockToken!));
        var retrieved = q.RetrieveDeferred(sequence, ReceiveMode.PeekLock)!;
        retrieved.Payload[0] = 7;
        Assert.Equal(SettlementResult.Success, q.Abandon(retrieved.LockToken!));
        Assert.Equal(original, Assert.Single(q.Peek()).Payload);
    }

    [Fact]
    public void QueueOptions_RequirePositiveValues()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            NewQueue(clock, new QueueOptions { MaxDeliveryCount = 0 }));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            NewQueue(clock, new QueueOptions { LockDuration = TimeSpan.Zero }));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            NewQueue(clock, new QueueOptions { DefaultTimeToLive = TimeSpan.Zero }));
    }

    [Fact]
    public void LockExpiry_ReturnsMessageAndCountsDelivery()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock, new QueueOptions { LockDuration = TimeSpan.FromSeconds(5) });
        q.Enqueue(MessageHelpers.New());
        var msg = q.Receive(ReceiveMode.PeekLock)!;

        clock.Advance(TimeSpan.FromSeconds(5));
        Assert.Equal(SettlementResult.LockLost, q.Complete(msg.LockToken!));

        var again = q.Receive(ReceiveMode.PeekLock);
        Assert.NotNull(again);
        Assert.Equal(2, again!.DeliveryCount);
    }

    // ---- Concurrency ----

    [Fact]
    public async Task ConcurrentReceivers_EachMessageSettledExactlyOnce()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var q = NewQueue(clock);
        const int total = 200;
        for (var i = 0; i < total; i++)
        {
            q.Enqueue(MessageHelpers.New());
        }

        var seen = new ConcurrentDictionary<long, byte>();
        var workers = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            while (true)
            {
                var msg = q.Receive(ReceiveMode.PeekLock);
                if (msg is null)
                {
                    return;
                }

                Assert.Equal(SettlementResult.Success, q.Complete(msg.LockToken!));
                Assert.True(seen.TryAdd(msg.SequenceNumber, 0));
            }
        }));

        await Task.WhenAll(workers);

        Assert.Equal(total, seen.Count);
        Assert.Equal(0, q.Count);
    }
}
