using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class MessageQueueSessionTests
{
    private static QueueOptions SessionOptions(TimeSpan? lockDuration = null) => new()
    {
        RequiresSession = true,
        LockDuration = lockDuration ?? TimeSpan.FromSeconds(30)
    };

    private static Message SessionMessage(string id, string sessionId) => new()
    {
        Payload = "x"u8.ToArray(),
        MessageId = id,
        SessionId = sessionId
    };

    [Fact]
    public void Session_messages_deliver_in_sequence_order_within_each_session()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", SessionOptions(), clock);
        queue.Enqueue(SessionMessage("s1-1", "s1"));
        queue.Enqueue(SessionMessage("s2-1", "s2"));
        queue.Enqueue(SessionMessage("s1-2", "s1"));
        queue.Enqueue(SessionMessage("s1-3", "s1"));
        queue.Enqueue(SessionMessage("s2-2", "s2"));

        Assert.Null(queue.Receive(ReceiveMode.PeekLock));
        Assert.NotNull(queue.TryAcquireSession("s1", "first"));
        Assert.NotNull(queue.TryAcquireSession("s2", "second"));

        var first = new List<string>();
        for (var i = 0; i < 3; i++)
        {
            Assert.True(queue.TryReceiveSession("s1", "first", ReceiveMode.PeekLock, out var received));
            Assert.NotNull(received);
            Assert.Equal("s1", received!.SessionId);
            first.Add(received.MessageId!);
            Assert.Equal(SettlementResult.Success, queue.Complete(received.LockToken!));
        }
        Assert.Equal(["s1-1", "s1-2", "s1-3"], first);

        var second = new List<string>();
        for (var i = 0; i < 2; i++)
        {
            Assert.True(queue.TryReceiveSession("s2", "second", ReceiveMode.PeekLock, out var received));
            Assert.NotNull(received);
            Assert.Equal("s2", received!.SessionId);
            second.Add(received.MessageId!);
            Assert.Equal(SettlementResult.Success, queue.Complete(received.LockToken!));
        }
        Assert.Equal(["s2-1", "s2-2"], second);
        Assert.False(queue.TryReceiveSession("s1", "second", ReceiveMode.PeekLock, out _));
        Assert.Equal(0, queue.Count);
    }

    [Fact]
    public void Session_receive_payload_is_isolated_from_stored_message()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", SessionOptions(), clock);
        byte[] expected = [1, 2, 3];
        queue.Enqueue(new Message { Payload = [1, 2, 3], MessageId = "m", SessionId = "s1" });
        Assert.NotNull(queue.TryAcquireSession("s1", "owner"));
        Assert.True(queue.TryReceiveSession("s1", "owner", ReceiveMode.PeekLock, out var received));
        received!.Payload[0] = 9;
        Assert.Equal(SettlementResult.Success, queue.Abandon(received.LockToken!));
        Assert.True(queue.TryReceiveSession("s1", "owner", ReceiveMode.PeekLock, out var again));
        Assert.Equal(expected, again!.Payload);
    }

    [Fact]
    public void Session_lock_is_exclusive_until_renewed_or_expired()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", SessionOptions(TimeSpan.FromSeconds(30)), clock);
        var lease = queue.TryAcquireSession("s1", "owner-1");
        Assert.NotNull(lease);
        Assert.Equal(clock.GetUtcNow() + TimeSpan.FromSeconds(30), lease!.LockedUntil);
        Assert.Null(queue.TryAcquireSession("s1", "owner-2"));
        Assert.True(queue.ValidateSessionLock("s1", "owner-1"));
        Assert.False(queue.ValidateSessionLock("s1", "owner-2"));

        clock.Advance(TimeSpan.FromSeconds(20));
        Assert.Null(queue.TryAcquireSession("s1", "owner-2"));
        Assert.Null(queue.RenewSessionLock("s1", "owner-2"));
        var renewed = queue.RenewSessionLock("s1", "owner-1");
        Assert.Equal(clock.GetUtcNow() + TimeSpan.FromSeconds(30), renewed);

        clock.Advance(TimeSpan.FromSeconds(29));
        Assert.Null(queue.TryAcquireSession("s1", "owner-2"));
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.False(queue.ValidateSessionLock("s1", "owner-1"));
        Assert.NotNull(queue.TryAcquireSession("s1", "owner-2"));
    }

    [Fact]
    public void Session_renewal_extends_locked_messages_and_release_redelivers_unsettled()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", SessionOptions(TimeSpan.FromSeconds(30)), clock);
        queue.Enqueue(SessionMessage("one", "s1"));
        queue.Enqueue(SessionMessage("two", "s1"));
        Assert.NotNull(queue.TryAcquireSession("s1", "owner-1"));

        Assert.True(queue.TryReceiveSession("s1", "owner-1", ReceiveMode.PeekLock, out var first));
        Assert.Equal(clock.GetUtcNow() + TimeSpan.FromSeconds(30), first!.LockedUntil);
        clock.Advance(TimeSpan.FromSeconds(20));
        Assert.NotNull(queue.RenewSessionLock("s1", "owner-1"));
        clock.Advance(TimeSpan.FromSeconds(20));
        Assert.Equal(SettlementResult.Success, queue.Complete(first.LockToken!));

        Assert.True(queue.TryReceiveSession("s1", "owner-1", ReceiveMode.PeekLock, out var second));
        Assert.NotNull(second);
        Assert.True(queue.ReleaseSessionLock("s1", "owner-1"));
        Assert.False(queue.ValidateSessionLock("s1", "owner-1"));
        Assert.NotNull(queue.TryAcquireSession("s1", "owner-2"));
        Assert.True(queue.TryReceiveSession("s1", "owner-2", ReceiveMode.PeekLock, out var redelivered));
        Assert.Equal(second!.SequenceNumber, redelivered!.SequenceNumber);
        Assert.Equal(2, redelivered.DeliveryCount);
        Assert.NotEqual(second.LockToken, redelivered.LockToken);
        Assert.Equal(SettlementResult.Success, queue.Complete(redelivered.LockToken!));
    }

    [Fact]
    public void Session_lock_expiry_releases_messages_and_requires_reacquisition()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", SessionOptions(TimeSpan.FromSeconds(10)), clock);
        queue.Enqueue(SessionMessage("one", "s1"));
        Assert.NotNull(queue.TryAcquireSession("s1", "owner-1"));
        Assert.True(queue.TryReceiveSession("s1", "owner-1", ReceiveMode.PeekLock, out var first));
        Assert.NotNull(first);

        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.False(queue.TryReceiveSession("s1", "owner-1", ReceiveMode.PeekLock, out _));
        Assert.False(queue.Complete(first!.LockToken!) == SettlementResult.Success);
        Assert.NotNull(queue.TryAcquireSession("s1", "owner-2"));
        Assert.True(queue.TryReceiveSession("s1", "owner-2", ReceiveMode.PeekLock, out var second));
        Assert.Equal(first.SequenceNumber, second!.SequenceNumber);
        Assert.Equal(2, second.DeliveryCount);
        Assert.Equal(SettlementResult.Success, queue.Complete(second.LockToken!));
    }

    [Fact]
    public void Deterministic_long_handler_over_five_minutes_renews_and_completes()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", SessionOptions(TimeSpan.FromSeconds(30)), clock);
        queue.Enqueue(SessionMessage("long", "s1"));
        Assert.NotNull(queue.TryAcquireSession("s1", "owner"));
        Assert.True(queue.TryReceiveSession("s1", "owner", ReceiveMode.PeekLock, out var message));
        Assert.NotNull(message);

        // 13 renewals, 25 seconds apart: a 325-second handler with 30-second locks.
        for (var i = 0; i < 13; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(25));
            Assert.NotNull(queue.RenewSessionLock("s1", "owner"));
            Assert.True(queue.ValidateSessionLock("s1", "owner"));
        }
        Assert.Equal(TimeSpan.FromSeconds(325), clock.GetUtcNow() - clock.Start);
        Assert.Equal(SettlementResult.Success, queue.Complete(message!.LockToken!));
        Assert.Equal(0, queue.Count);
    }

    [Fact]
    public void Session_state_requires_ownership_and_lists_updated_sessions()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", SessionOptions(), clock);
        Assert.NotNull(queue.TryAcquireSession("s1", "owner"));
        Assert.True(queue.TryGetSessionState("s1", "owner", out var initial));
        Assert.Null(initial);
        Assert.False(queue.TrySetSessionState("s1", "other", "bad"u8.ToArray()));
        Assert.True(queue.TrySetSessionState("s1", "owner", "state-1"u8.ToArray()));
        Assert.True(queue.TryGetSessionState("s1", "owner", out var stored));
        Assert.Equal("state-1"u8.ToArray(), stored);
        stored![0] = (byte)'X';
        Assert.True(queue.TryGetSessionState("s1", "owner", out var unchanged));
        Assert.Equal("state-1"u8.ToArray(), unchanged);

        Assert.Equal(["s1"], queue.GetMessageSessions(DateTimeOffset.MaxValue, 0, 100));
        var updatedAt = clock.GetUtcNow();
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(["s1"], queue.GetMessageSessions(updatedAt, 0, 100));
        Assert.Empty(queue.GetMessageSessions(clock.GetUtcNow().AddSeconds(1), 0, 100));
        Assert.True(queue.ReleaseSessionLock("s1", "owner"));

        // State outlives the session lease and keeps the session listed.
        Assert.Equal(["s1"], queue.GetMessageSessions(DateTimeOffset.MaxValue, 0, 100));
        Assert.NotNull(queue.TryAcquireSession("s1", "next"));
        Assert.False(queue.TryGetSessionState("s1", "stale", out _));
        Assert.True(queue.TrySetSessionState("s1", "next", null));
        Assert.True(queue.TryGetSessionState("s1", "next", out var cleared));
        Assert.Null(cleared);
        Assert.Empty(queue.GetMessageSessions(DateTimeOffset.MaxValue, 0, 100));
    }

    [Fact]
    public void Session_accept_next_selects_unlocked_session_and_ignores_locked_one()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", SessionOptions(), clock);
        queue.Enqueue(SessionMessage("a", "s1"));
        queue.Enqueue(SessionMessage("b", "s2"));
        var first = queue.AcquireNextSession("owner-1");
        Assert.Equal("s1", first!.SessionId);
        var second = queue.AcquireNextSession("owner-2");
        Assert.Equal("s2", second!.SessionId);
        Assert.Null(queue.AcquireNextSession("owner-3"));
        Assert.True(queue.ReleaseSessionLock("s1", "owner-1"));
        Assert.Equal("s1", queue.AcquireNextSession("owner-3")!.SessionId);
    }

    [Fact]
    public void Session_deferred_retrieval_is_lock_owned_and_cross_session_isolated()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", SessionOptions(TimeSpan.FromSeconds(30)), clock);
        queue.Enqueue(SessionMessage("a1", "A"));
        queue.Enqueue(SessionMessage("b1", "B"));
        queue.Enqueue(SessionMessage("a2", "A"));
        var leaseA = queue.TryAcquireSession("A", "owner-a");
        var leaseB = queue.TryAcquireSession("B", "owner-b");
        Assert.NotNull(leaseA);
        Assert.NotNull(leaseB);

        Assert.True(queue.TryReceiveSession("A", "owner-a", ReceiveMode.PeekLock, out var a1));
        Assert.Equal(SettlementResult.Success, queue.Defer(a1!.LockToken!));
        Assert.True(queue.TryReceiveSession("B", "owner-b", ReceiveMode.PeekLock, out var b1));
        Assert.Equal(SettlementResult.Success, queue.Defer(b1!.LockToken!));

        Assert.Null(queue.RetrieveDeferredSession("A", "owner-b", [a1.SequenceNumber], ReceiveMode.PeekLock));
        Assert.Empty(queue.RetrieveDeferredSession("A", "owner-a", [b1.SequenceNumber], ReceiveMode.PeekLock)!);
        Assert.True(queue.Complete(b1.LockToken!) == SettlementResult.LockLost);

        var retrieved = queue.RetrieveDeferredSession("A", "owner-a", [a1.SequenceNumber], ReceiveMode.PeekLock);
        Assert.NotNull(retrieved);
        var deferred = Assert.Single(retrieved!);
        Assert.Equal(a1.SequenceNumber, deferred.SequenceNumber);
        Assert.Equal("A", deferred.SessionId);
        Assert.Equal(leaseA!.LockedUntil, deferred.LockedUntil);

        var removed = queue.RetrieveDeferredSession("B", "owner-b", [b1.SequenceNumber], ReceiveMode.ReceiveAndDelete);
        Assert.NotNull(removed);
        Assert.Equal("b1", Assert.Single(removed!).MessageId);

        clock.Advance(TimeSpan.FromSeconds(20));
        var renewed = queue.RenewSessionLock("A", "owner-a");
        Assert.NotNull(renewed);
        clock.Advance(TimeSpan.FromSeconds(20));
        Assert.Equal(SettlementResult.Success, queue.Complete(deferred.LockToken!));

        Assert.True(queue.TryReceiveSession("A", "owner-a", ReceiveMode.PeekLock, out var a2));
        Assert.Equal("a2", a2!.MessageId);
        Assert.Equal(SettlementResult.Success, queue.Complete(a2.LockToken!));
    }

    [Fact]
    public void Session_deferred_retrieval_loses_access_after_lock_expiry()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", SessionOptions(TimeSpan.FromSeconds(10)), clock);
        queue.Enqueue(SessionMessage("a1", "A"));
        Assert.NotNull(queue.TryAcquireSession("A", "owner-a"));
        Assert.True(queue.TryReceiveSession("A", "owner-a", ReceiveMode.PeekLock, out var message));
        Assert.Equal(SettlementResult.Success, queue.Defer(message!.LockToken!));
        var retrieved = queue.RetrieveDeferredSession("A", "owner-a", [message.SequenceNumber], ReceiveMode.PeekLock);
        Assert.NotNull(retrieved);
        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.Null(queue.RetrieveDeferredSession("A", "owner-a", [message.SequenceNumber], ReceiveMode.PeekLock));
        Assert.False(queue.ValidateSessionMessageToken("A", "owner-a", Assert.Single(retrieved!).LockToken!));
    }

    [Fact]
    public void Session_duplicate_detection_is_entity_wide_and_survives_sqlite_reopen()
    {
        var directory = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        var database = Path.Combine(directory, "sessions-dedup.db");
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var options = new QueueOptions
        {
            RequiresSession = true,
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5),
            LockDuration = TimeSpan.FromSeconds(30)
        };

        try
        {
            using (var queue = new MessageQueue("orders", database, options, clock))
            {
                Assert.True(queue.Enqueue(SessionMessageWithId("A", "shared")) > 0);
                Assert.Equal(0, queue.Enqueue(SessionMessageWithId("B", "shared")));
                Assert.True(queue.Enqueue(SessionMessageWithId("B", "beta-1")) > 0);
                Assert.True(queue.Enqueue(SessionMessageWithId("A", "alpha-2")) > 0);
                Assert.Equal(0, queue.Enqueue(SessionMessageWithId("A", "shared")));

                Assert.NotNull(queue.TryAcquireSession("A", "owner-a"));
                Assert.True(queue.TryReceiveSession("A", "owner-a", ReceiveMode.PeekLock, out var a1));
                Assert.Equal("shared", a1!.MessageId);
                Assert.Equal(SettlementResult.Success, queue.Complete(a1.LockToken!));
            }

            using (var reopened = new MessageQueue("orders", database, options, clock))
            {
                Assert.Equal(0, reopened.Enqueue(SessionMessageWithId("B", "shared")));
                Assert.True(reopened.Enqueue(SessionMessageWithId("B", "beta-2")) > 0);
                Assert.NotNull(reopened.TryAcquireSession("A", "owner-a2"));
                Assert.True(reopened.TryReceiveSession("A", "owner-a2", ReceiveMode.PeekLock, out var a2));
                Assert.Equal("alpha-2", a2!.MessageId);
                Assert.Equal(SettlementResult.Success, reopened.Complete(a2.LockToken!));

                Assert.NotNull(reopened.TryAcquireSession("B", "owner-b"));
                var beta = new List<string>();
                while (reopened.TryReceiveSession("B", "owner-b", ReceiveMode.PeekLock, out var received) && received is not null)
                {
                    beta.Add(received.MessageId!);
                    Assert.Equal(SettlementResult.Success, reopened.Complete(received.LockToken!));
                }
                Assert.Equal(["beta-1", "beta-2"], beta);
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static Message SessionMessageWithId(string sessionId, string messageId) => new()
    {
        Payload = "x"u8.ToArray(),
        MessageId = messageId,
        SessionId = sessionId
    };

    [Fact]
    public void Session_messages_and_state_survive_sqlite_reopen()
    {
        var directory = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        var database = Path.Combine(directory, "sessions.db");
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        try
        {
            using (var queue = new MessageQueue("orders", database, SessionOptions(), clock))
            {
                queue.Enqueue(SessionMessage("one", "s1"));
                queue.Enqueue(SessionMessage("two", "s1"));
                Assert.NotNull(queue.TryAcquireSession("s1", "owner"));
                Assert.True(queue.TryReceiveSession("s1", "owner", ReceiveMode.PeekLock, out var first));
                Assert.Equal(SettlementResult.Success, queue.Complete(first!.LockToken!));
                Assert.True(queue.TrySetSessionState("s1", "owner", "saved"u8.ToArray()));
                Assert.True(queue.ReleaseSessionLock("s1", "owner"));
            }

            using (var reopened = new MessageQueue("orders", database, SessionOptions(), clock))
            {
                Assert.NotNull(reopened.TryAcquireSession("s1", "reopened"));
                Assert.True(reopened.TryGetSessionState("s1", "reopened", out var state));
                Assert.Equal("saved"u8.ToArray(), state);
                Assert.True(reopened.TryReceiveSession("s1", "reopened", ReceiveMode.PeekLock, out var remaining));
                Assert.NotNull(remaining);
                Assert.Equal("two", remaining!.MessageId);
                Assert.Equal("s1", remaining.SessionId);
                Assert.Equal(SettlementResult.Success, reopened.Complete(remaining.LockToken!));
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }
}
