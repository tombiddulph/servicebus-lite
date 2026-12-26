using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class MessageQueueSnapshotTests
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public void Snapshot_restores_messages_deadlines_sequence_duplicates_and_releases_locks()
    {
        var clock = new FakeTimeProvider(Start);
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10),
            LockDuration = TimeSpan.FromSeconds(30),
            MaxDeliveryCount = 3
        }, clock);
        var consumed = queue.Enqueue(MessageHelpers.New("consumed"));
        var consumedMessage = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(consumed, consumedMessage.SequenceNumber);
        Assert.Equal(SettlementResult.Success, queue.Complete(consumedMessage.LockToken!));
        var deferredSequence = queue.Enqueue(MessageHelpers.New("deferred"));
        var deferredMessage = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, queue.Defer(deferredMessage.LockToken!));
        var scheduledSequence = queue.Schedule(MessageHelpers.New("scheduled"), Start.AddMinutes(5));
        var held = queue.Enqueue(MessageHelpers.New("held"));
        var heldMessage = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(held, heldMessage.SequenceNumber);
        var oldToken = heldMessage.LockToken!;
        var active = queue.Enqueue(MessageHelpers.New("active"));
        var oldActivity = queue.LastActivityUtc;
        var snapshot = queue.CaptureSnapshot();

        Assert.Equal(MessageState.Locked, heldMessage.State);

        queue.Purge();
        Assert.Equal(0, queue.Count);
        clock.Advance(TimeSpan.FromMinutes(1));
        queue.RestoreSnapshot(snapshot);

        Assert.Equal(oldActivity, queue.LastActivityUtc);
        Assert.Equal(SettlementResult.LockLost, queue.Complete(oldToken));

        var activeMessages = queue.Peek(10);
        Assert.Contains(activeMessages, message => message.SequenceNumber == active && message.State == MessageState.Active);
        Assert.Contains(activeMessages, message => message.SequenceNumber == held && message.State == MessageState.Active);
        Assert.DoesNotContain(activeMessages, message => message.SequenceNumber == deferredSequence);
        Assert.DoesNotContain(activeMessages, message => message.SequenceNumber == consumed);
        Assert.DoesNotContain(activeMessages, message => message.SequenceNumber == scheduledSequence);

        var restoredDeferred = queue.RetrieveDeferred(deferredSequence, ReceiveMode.PeekLock);
        Assert.NotNull(restoredDeferred);
        Assert.Equal("deferred", restoredDeferred.MessageId);
        Assert.Equal(SettlementResult.Success, queue.Complete(restoredDeferred.LockToken!));

        // Deleted high sequence numbers still advance the restored counter so numbers never collide.
        var nextSequence = queue.Enqueue(MessageHelpers.New("after-restore"));
        Assert.True(nextSequence > consumed);
        Assert.True(nextSequence > held);
        Assert.True(nextSequence > scheduledSequence);

        // Duplicate detection keeps the captured window, including ids whose messages were consumed.
        Assert.Equal(0, queue.Enqueue(MessageHelpers.New("consumed")));
        Assert.Equal(0, queue.Enqueue(MessageHelpers.New("active")));

        clock.Advance(TimeSpan.FromMinutes(5));
        Assert.Equal(MessageState.Active, queue.Peek(20).Single(message => message.SequenceNumber == scheduledSequence).State);
    }

    [Fact]
    public void Snapshot_restores_session_state_without_pre_restore_session_ownership()
    {
        var clock = new FakeTimeProvider(Start);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(30)
        }, clock);
        queue.Enqueue(new Message
        {
            Payload = "session-message"u8.ToArray(),
            MessageId = "m1",
            SessionId = "s1"
        });
        Assert.NotNull(queue.TryAcquireSession("s1", "old-owner"));
        Assert.True(queue.TryReceiveSession("s1", "old-owner", ReceiveMode.PeekLock, out var received));
        Assert.NotNull(received);
        Assert.True(queue.TrySetSessionState("s1", "old-owner", "state-bytes"u8.ToArray()));

        var snapshot = queue.CaptureSnapshot();
        queue.Purge();
        queue.RestoreSnapshot(snapshot);

        Assert.False(queue.ValidateSessionLock("s1", "old-owner"));
        Assert.False(queue.TryReceiveSession("s1", "old-owner", ReceiveMode.PeekLock, out _));
        var acquired = queue.TryAcquireSession("s1", "new-owner");
        Assert.NotNull(acquired);
        Assert.True(queue.TryGetSessionState("s1", "new-owner", out var state));
        Assert.Equal("state-bytes"u8.ToArray(), state);
        Assert.True(queue.TryReceiveSession("s1", "new-owner", ReceiveMode.PeekLock, out var redelivered));
        Assert.NotNull(redelivered);
        Assert.Equal(received!.SequenceNumber, redelivered!.SequenceNumber);
        Assert.NotEqual(received.LockToken, redelivered.LockToken);
    }
}
