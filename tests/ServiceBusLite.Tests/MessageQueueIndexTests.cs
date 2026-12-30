using System.Reflection;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class MessageQueueIndexTests : IDisposable
{
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("servicebus-lite-index-");

    public void Dispose() => _directory.Delete(recursive: true);

    private MessageQueue NewQueue(FakeTimeProvider clock, QueueOptions? options = null, bool durable = false) =>
        durable
            ? new MessageQueue("q", Path.Combine(_directory.FullName, Guid.NewGuid().ToString("N") + ".db"), options, clock)
            : new MessageQueue("q", options, clock);

    private static Message SessionMessage(string id, string sessionId, TimeSpan? ttl = null) => new()
    {
        Payload = "x"u8.ToArray(),
        MessageId = id,
        SessionId = sessionId,
        TimeToLive = ttl,
    };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Empty_queue_discards_settled_deadlines_for_each_ttl(bool durable)
    {
        foreach (var ttl in new TimeSpan?[] { null, TimeSpan.FromDays(1), TimeSpan.MaxValue })
        {
            var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
            using var queue = NewQueue(clock, durable: durable);
            for (int i = 0; i < 100; i++)
            {
                queue.Enqueue(MessageHelpers.New("item", ttl));
                var locked = queue.Receive(ReceiveMode.PeekLock)!;
                Assert.Equal(ttl.HasValue ? 2 : 1, queue.DeadlineCounts.General);
                Assert.Equal(SettlementResult.Success, queue.Complete(locked.LockToken!));
                Assert.Equal((0, 0), queue.DeadlineCounts);
            }
            clock.Advance(TimeSpan.FromDays(2));
            Assert.Equal(0, queue.Inspect(maxMessages: 0).Counts.Total);
            Assert.Equal((0, 0), queue.DeadlineCounts);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Settling_a_backlog_keeps_live_locks_and_expiries(bool durable)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var queue = NewQueue(clock, durable: durable);
        queue.Enqueue(MessageHelpers.New("locked", TimeSpan.FromDays(1)));
        var locked = queue.Receive(ReceiveMode.PeekLock)!;
        for (int i = 0; i < 200; i++)
        {
            queue.Enqueue(MessageHelpers.New("settle", TimeSpan.MaxValue));
        }
        queue.Enqueue(MessageHelpers.New("expires", TimeSpan.FromSeconds(10)));
        for (int i = 0; i < 200; i++)
        {
            var delivery = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, queue.Complete(delivery.LockToken!));
        }
        Assert.InRange(queue.DeadlineCounts.General, 3, 70);
        Assert.Equal(new QueueCounts(1, 1, 0, 0), queue.Inspect(maxMessages: 0).Counts);
        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.Equal(0, queue.Count);
        clock.Advance(TimeSpan.FromSeconds(50));
        Assert.Equal(locked.SequenceNumber, queue.Receive(ReceiveMode.ReceiveAndDelete)!.SequenceNumber);
        Assert.Equal((0, 0), queue.DeadlineCounts);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Renewal_and_cancellation_preserve_live_deadlines(bool durable)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var queue = NewQueue(
            clock,
            new QueueOptions
            {
                LockDuration = TimeSpan.FromMinutes(1),
                DeadLetterOnExpiration = true,
            },
            durable
        );
        queue.Enqueue(MessageHelpers.New("locked", TimeSpan.FromSeconds(30)));
        var delivery = queue.Receive(ReceiveMode.PeekLock)!;
        var at = clock.GetUtcNow().AddSeconds(10);
        queue.Schedule(MessageHelpers.New("first"), at);
        queue.Schedule(MessageHelpers.New("second"), at);
        for (int i = 0; i < 200; i++)
        {
            clock.Advance(TimeSpan.FromMilliseconds(10));
            Assert.NotNull(queue.RenewLock(delivery.LockToken!));
            Assert.True(
                queue.CancelScheduled(queue.Schedule(MessageHelpers.New(), at.AddHours(1)))
            );
        }
        Assert.InRange(queue.DeadlineCounts.General, 2, 72);
        Assert.InRange(queue.DeadlineCounts.Scheduled, 2, 68);
        Assert.Equal((true, at), queue.GetScheduledState());
        clock.Advance(at - clock.GetUtcNow());
        Assert.Equal(["first", "second"], queue.Peek().Select(m => m.MessageId));
        clock.Advance(TimeSpan.FromSeconds(50));
        Assert.Equal(1, queue.Inspect(maxMessages: 0).Counts.Locked);
        clock.Advance(TimeSpan.FromSeconds(2));
        Assert.Equal("locked", Assert.Single(queue.DeadLetterQueue.Peek()).MessageId);
    }

    [Fact]
    public void Compaction_during_routing_retries_only_unpublished_schedules_in_order()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var source = NewQueue(clock);
        using var target = new MessageQueue("target", timeProvider: clock);
        var now = clock.GetUtcNow();
        var later = now.AddHours(1);
        foreach (var id in new[] { "first", "second", "third" })
        {
            source.Schedule(MessageHelpers.New(id), now);
        }
        source.Schedule(MessageHelpers.New("later"), later);
        var failure = new InvalidOperationException("Routing failed");
        var error = Assert.Throws<InvalidOperationException>(() => source.PublishDue(message =>
        {
            if (message.MessageId == "second")
            {
                // The first publication committed. Both remaining due records are claimed
                // outside the lock. Force both heaps to compact behind the future schedule.
                for (int i = 0; i < 100; i++)
                {
                    var sequence = source.Schedule(MessageHelpers.New(ttl: TimeSpan.FromDays(1)), now.AddHours(2));
                    Assert.True(source.CancelScheduled(sequence));
                }
                Assert.InRange(source.DeadlineCounts.General, 0, 70);
                Assert.InRange(source.DeadlineCounts.Scheduled, 1, 70);
                Assert.Equal((true, later), source.GetScheduledState());
                throw failure;
            }
            return [(target, message, null)];
        }));
        Assert.Same(failure, error);
        Assert.Equal("first", Assert.Single(target.Peek()).MessageId);
        Assert.Equal((true, now), source.GetScheduledState());
        source.PublishDue(message => [(target, message, null)]);
        Assert.Equal(["first", "second", "third"], target.Peek().Select(m => m.MessageId));
        Assert.Equal((true, later), source.GetScheduledState());
        clock.Advance(later - now);
        source.PublishDue(message => [(target, message, null)]);
        Assert.Equal(["first", "second", "third", "later"], target.Peek().Select(m => m.MessageId));
        Assert.Equal((0, 0), source.DeadlineCounts);
        Assert.Equal(0, source.Inspect(maxMessages: 0).Counts.Total);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Expiring_last_messages_reclaims_only_unowned_stateless_sessions(bool durable)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var queue = NewQueue(clock, new QueueOptions { RequiresSession = true }, durable);
        var ttl = TimeSpan.FromSeconds(1);
        queue.Enqueue(SessionMessage("leased", "remaining", ttl));
        Assert.NotNull(queue.TryAcquireSession("remaining", "owner"));
        queue.Enqueue(SessionMessage("saved", "stateful", ttl));
        Assert.NotNull(queue.TryAcquireSession("stateful", "owner"));
        Assert.True(queue.TrySetSessionState("stateful", "owner", [42]));
        Assert.True(queue.ReleaseSessionLock("stateful", "owner"));
        for (int i = 0; i < 4096; i++)
        {
            var id = $"s{i}";
            queue.Enqueue(SessionMessage(id, id, ttl));
            Assert.NotNull(queue.TryAcquireSession(id, "owner"));
            Assert.True(queue.ReleaseSessionLock(id, "owner"));
        }

        clock.Advance(ttl);
        Assert.Equal(0, queue.Count);
        Assert.Equal(2, queue.CaptureSnapshot().Sessions.Count);
        Assert.NotNull(queue.TryAcquireSession("stateful", "next"));
        Assert.True(queue.TryGetSessionState("stateful", "next", out var state));
        Assert.Equal(new byte[] { 42 }, state);
        Assert.True(queue.TrySetSessionState("stateful", "next", null));
        Assert.True(queue.ReleaseSessionLock("stateful", "next"));
        AssertBoundedRenewals(queue, clock);
    }

    [Fact]
    public void Rollback_restores_scheduled_session_after_last_message_cleanup()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var queue = NewQueue(clock, new QueueOptions { RequiresSession = true });
        var sequence = queue.Schedule(SessionMessage("item", "A"), clock.GetUtcNow().AddSeconds(1));
        Assert.NotNull(queue.TryAcquireSession("A", "owner"));
        Assert.True(queue.ReleaseSessionLock("A", "owner"));
        var checkpoint = queue.CaptureTransactionCheckpoint();
        Assert.True(queue.CancelScheduled(sequence));
        Assert.Empty(queue.CaptureSnapshot().Sessions);
        queue.RestoreTransactionCheckpoint(checkpoint);
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal("A", queue.AcquireNextSession("next")?.SessionId);
        Assert.True(
            queue.TryReceiveSession("A", "next", ReceiveMode.ReceiveAndDelete, out var message)
        );
        Assert.Equal(sequence, message!.SequenceNumber);
        Assert.True(queue.ReleaseSessionLock("A", "next"));
        Assert.Empty(queue.CaptureSnapshot().Sessions);
    }

    [Fact]
    public void Renewals_after_session_churn_have_bounded_session_storage()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var queue = NewQueue(clock, new QueueOptions { RequiresSession = true });
        Assert.NotNull(queue.TryAcquireSession("remaining", "owner"));
        for (int i = 0; i < 4096; i++)
        {
            Assert.NotNull(queue.TryAcquireSession($"s{i}", "owner"));
        }
        for (int i = 0; i < 4096; i++)
        {
            Assert.True(queue.ReleaseSessionLock($"s{i}", "owner"));
        }
        AssertBoundedRenewals(queue, clock);
    }

    private static void AssertBoundedRenewals(MessageQueue queue, FakeTimeProvider clock)
    {
        // Bound the slots visited by each rebuild without relying on wall-clock timings.
        var sessions = typeof(MessageQueue).GetField("_sessions", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(queue)!;
        var capacity = (int)sessions.GetType().GetProperty("Capacity")!.GetValue(sessions)!;
        Assert.InRange(capacity, 1, 256);
        for (int i = 0; i < 200; i++)
        {
            Assert.NotNull(queue.RenewSessionLock("remaining", "owner"));
        }
        Assert.InRange(queue.DeadlineCounts.General, 1, 66);
        clock.Advance(TimeSpan.FromMinutes(1));
        Assert.False(queue.ValidateSessionLock("remaining", "owner"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Empty_queue_retains_renewed_session_lease_until_expiry(bool durable)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var queue = NewQueue(clock, new QueueOptions { RequiresSession = true }, durable);
        queue.Enqueue(SessionMessage("item", "A"));
        Assert.NotNull(queue.TryAcquireSession("A", "owner"));
        Assert.True(queue.TryReceiveSession("A", "owner", ReceiveMode.PeekLock, out var delivery));
        Assert.Equal(SettlementResult.Success, queue.Complete(delivery!.LockToken!));
        for (int i = 0; i < 200; i++)
        {
            clock.Advance(TimeSpan.FromMilliseconds(10));
            Assert.NotNull(queue.RenewSessionLock("A", "owner"));
        }
        Assert.InRange(queue.DeadlineCounts.General, 1, 66);
        clock.Advance(TimeSpan.FromSeconds(58));
        Assert.Null(queue.TryAcquireSession("A", "next"));
        clock.Advance(TimeSpan.FromSeconds(2));
        Assert.NotNull(queue.TryAcquireSession("A", "next"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Settlement_updates_lock_and_active_indexes_when_states_are_mixed(bool durable)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = NewQueue(clock, new QueueOptions { LockDuration = TimeSpan.FromHours(1) }, durable);
        var first = queue.Enqueue(MessageHelpers.New("first"));
        var second = queue.Enqueue(MessageHelpers.New("second"));
        var third = queue.Enqueue(MessageHelpers.New("third"));
        var fourth = queue.Enqueue(MessageHelpers.New("fourth"));

        var firstDelivery = queue.Receive(ReceiveMode.PeekLock)!;
        var secondDelivery = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(first, firstDelivery.SequenceNumber);
        Assert.Equal(second, secondDelivery.SequenceNumber);
        Assert.Equal(SettlementResult.Success, queue.Defer(secondDelivery.LockToken!));
        var scheduled = queue.Schedule(MessageHelpers.New("scheduled"), clock.GetUtcNow() + TimeSpan.FromMinutes(5));
        var fifth = queue.Enqueue(MessageHelpers.New("fifth"));

        Assert.Equal([third, fourth, fifth], queue.Peek().Select(message => message.SequenceNumber));
        Assert.Equal(third, queue.Receive(ReceiveMode.PeekLock)!.SequenceNumber);
        Assert.Equal(fourth, queue.Receive(ReceiveMode.ReceiveAndDelete)!.SequenceNumber);
        Assert.Equal(fifth, queue.Receive(ReceiveMode.PeekLock)!.SequenceNumber);

        Assert.NotNull(queue.RenewLock(firstDelivery.LockToken!));
        Assert.Equal(SettlementResult.Success, queue.Complete(firstDelivery.LockToken!));
        Assert.Equal(SettlementResult.LockLost, queue.Complete(firstDelivery.LockToken!));
        Assert.Equal(SettlementResult.LockLost, queue.Complete(secondDelivery.LockToken!));

        var retrieved = queue.RetrieveDeferred(second, ReceiveMode.PeekLock)!;
        Assert.Equal(second, retrieved.SequenceNumber);
        Assert.Equal(SettlementResult.Success, queue.DeadLetter(retrieved.LockToken!, "mixed"));
        Assert.Equal("mixed", queue.DeadLetterQueue.Receive(ReceiveMode.ReceiveAndDelete)!.DeadLetterReason);

        clock.Advance(TimeSpan.FromMinutes(5));
        Assert.Equal([scheduled], queue.Peek().Select(message => message.SequenceNumber));
        var scheduledDelivery = queue.Receive(ReceiveMode.ReceiveAndDelete);
        Assert.Equal(scheduled, scheduledDelivery!.SequenceNumber);
        Assert.Equal(0, queue.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Deadlines_expire_and_activate_without_scanning_mixed_entries(bool durable)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = NewQueue(clock, new QueueOptions
        {
            LockDuration = TimeSpan.FromSeconds(10),
            DeadLetterOnExpiration = true,
        }, durable);

        queue.Enqueue(MessageHelpers.New("locked-live", TimeSpan.FromSeconds(5)));
        var live = queue.Receive(ReceiveMode.PeekLock)!;
        queue.Enqueue(MessageHelpers.New("deferred", TimeSpan.FromSeconds(4)));
        var deferred = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, queue.Defer(deferred.LockToken!));
        queue.Enqueue(MessageHelpers.New("active", TimeSpan.FromSeconds(5)));
        queue.Schedule(MessageHelpers.New("scheduled", TimeSpan.FromSeconds(6)), clock.GetUtcNow() + TimeSpan.FromSeconds(3));

        clock.Advance(TimeSpan.FromSeconds(3));
        Assert.Equal(new QueueCounts(2, 1, 1, 0), queue.Inspect(maxMessages: 0).Counts);

        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(new QueueCounts(2, 1, 0, 0), queue.Inspect(maxMessages: 0).Counts);
        Assert.Equal(["deferred"], queue.DeadLetterQueue.Peek().Select(message => message.MessageId));

        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(new QueueCounts(1, 1, 0, 0), queue.Inspect(maxMessages: 0).Counts);
        Assert.Equal(["deferred", "active"], queue.DeadLetterQueue.Peek().Select(message => message.MessageId));

        clock.Advance(TimeSpan.FromSeconds(4));
        Assert.Equal(new QueueCounts(0, 1, 0, 0), queue.Inspect(maxMessages: 0).Counts);
        Assert.Equal(["deferred", "active", "scheduled"], queue.DeadLetterQueue.Peek().Select(message => message.MessageId));

        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(new QueueCounts(0, 0, 0, 0), queue.Inspect(maxMessages: 0).Counts);
        Assert.Equal(["deferred", "active", "scheduled", "locked-live"],
            queue.DeadLetterQueue.Peek().Select(message => message.MessageId));
        Assert.Equal(SettlementResult.LockLost, queue.Abandon(live.LockToken!));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Session_receives_skip_locked_deferred_and_scheduled_messages(bool durable)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = NewQueue(clock, new QueueOptions
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(30),
        }, durable);
        queue.Enqueue(SessionMessage("a1", "A"));
        queue.Enqueue(SessionMessage("b1", "B"));
        queue.Enqueue(SessionMessage("a2", "A"));
        queue.Enqueue(SessionMessage("b2", "B"));
        queue.Enqueue(SessionMessage("a3", "A"));
        queue.Schedule(SessionMessage("a-future", "A"), clock.GetUtcNow() + TimeSpan.FromMinutes(10));
        queue.Enqueue(SessionMessage("c1", "C"));

        Assert.Equal("A", queue.AcquireNextSession("owner-a")!.SessionId);
        Assert.Equal("B", queue.TryAcquireSession("B", "owner-b")!.SessionId);
        Assert.True(queue.TryReceiveSession("A", "owner-a", ReceiveMode.PeekLock, out var a1));
        Assert.True(queue.TryReceiveSession("A", "owner-a", ReceiveMode.PeekLock, out var a2));
        Assert.True(queue.TryReceiveSession("A", "owner-a", ReceiveMode.PeekLock, out var a3));
        Assert.Equal(["a1", "a2", "a3"], new[] { a1, a2, a3 }.Select(message => message!.MessageId));
        Assert.Equal(SettlementResult.Success, queue.Defer(a1!.LockToken!));
        Assert.True(queue.TryReceiveSession("B", "owner-b", ReceiveMode.PeekLock, out var b1));
        Assert.Equal("b1", b1!.MessageId);

        // A and B are leased, and their active/deferred/locked work is ahead of C.
        Assert.Equal("C", queue.AcquireNextSession("owner-c")!.SessionId);
        Assert.True(queue.TryReceiveSession("C", "owner-c", ReceiveMode.PeekLock, out var c1));
        Assert.Equal("c1", c1!.MessageId);
        Assert.Equal(SettlementResult.Success, queue.Complete(c1.LockToken!));
        Assert.True(queue.ReleaseSessionLock("C", "owner-c"));
        Assert.NotNull(queue.RenewSessionLock("A", "owner-a"));
        Assert.True(queue.ValidateSessionMessageToken("A", "owner-a", a2!.LockToken!));
        Assert.False(queue.ValidateSessionMessageToken("A", "owner-a", b1.LockToken!));

        Assert.True(queue.ReleaseSessionLock("A", "owner-a"));
        Assert.False(queue.ValidateSessionMessageToken("A", "owner-a", a2.LockToken!));
        Assert.Equal("A", queue.AcquireNextSession("next-a")!.SessionId);
        Assert.True(queue.TryReceiveSession("A", "next-a", ReceiveMode.PeekLock, out var redelivered));
        Assert.Equal("a2", redelivered!.MessageId);
        Assert.Equal(2, redelivered.DeliveryCount);
        Assert.True(queue.TryReceiveSession("A", "next-a", ReceiveMode.PeekLock, out var a3Again));
        Assert.Equal("a3", a3Again!.MessageId);
        Assert.True(queue.TryReceiveSession("B", "owner-b", ReceiveMode.PeekLock, out var b2));
        Assert.Equal("b2", b2!.MessageId);

        Assert.Equal(SettlementResult.Success, queue.Complete(redelivered.LockToken!));
        Assert.Equal(SettlementResult.Success, queue.Complete(a3Again.LockToken!));
        Assert.Equal(SettlementResult.Success, queue.Complete(b1.LockToken!));
        Assert.Equal(SettlementResult.Success, queue.Complete(b2.LockToken!));
        Assert.True(queue.ReleaseSessionLock("B", "owner-b"));
        Assert.NotNull(queue.RetrieveDeferredSession("A", "next-a", [a1.SequenceNumber], ReceiveMode.ReceiveAndDelete));

        clock.Advance(TimeSpan.FromMinutes(10));
        Assert.NotNull(queue.TryAcquireSession("A", "final"));
        Assert.True(queue.TryReceiveSession("A", "final", ReceiveMode.PeekLock, out var future));
        Assert.Equal("a-future", future!.MessageId);
        Assert.Equal(SettlementResult.Success, queue.Complete(future.LockToken!));
        Assert.True(queue.ReleaseSessionLock("A", "final"));
        Assert.Empty(queue.GetMessageSessions(DateTimeOffset.MaxValue, 0, 100));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Mid_queue_paging_seeks_across_mixed_states(bool durable)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = NewQueue(clock, new QueueOptions { LockDuration = TimeSpan.FromHours(1) }, durable);
        var states = new Dictionary<long, (string Id, MessageState State)>();
        for (var index = 1; index <= 600; index++)
        {
            var id = $"message-{index}";
            if (index % 7 == 0)
            {
                var sequence = queue.Schedule(MessageHelpers.New(id), clock.GetUtcNow() + TimeSpan.FromHours(1));
                states.Add(sequence, (id, MessageState.Scheduled));
            }
            else
            {
                var sequence = queue.Enqueue(MessageHelpers.New(id));
                states.Add(sequence, (id, MessageState.Active));
            }
        }

        var lockedTokens = new List<string>();
        for (var index = 0; index < 100; index++)
        {
            var message = queue.Receive(ReceiveMode.PeekLock)!;
            lockedTokens.Add(message.LockToken!);
            states[message.SequenceNumber] = (message.MessageId!, MessageState.Locked);
        }
        for (var index = 0; index < 80; index++)
        {
            var message = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, queue.Defer(message.LockToken!));
            states[message.SequenceNumber] = (message.MessageId!, MessageState.Deferred);
        }

        var expectedPage = states.OrderBy(pair => pair.Key).SkipWhile(pair => pair.Key < 300).Take(100).ToArray();
        var page = queue.Inspect(fromSequenceNumber: 300, maxMessages: 100);
        Assert.Equal(expectedPage.Select(pair => pair.Key), page.Messages.Select(message => message.SequenceNumber));
        Assert.Equal(expectedPage.Select(pair => pair.Value.Id), page.Messages.Select(message => message.MessageId));
        Assert.Equal(expectedPage.Select(pair => pair.Value.State), page.Messages.Select(message => message.State));
        Assert.Equal(400, page.NextSequenceNumber);
        Assert.Equal(new QueueCounts(
                states.Values.Count(item => item.State == MessageState.Active),
                states.Values.Count(item => item.State == MessageState.Locked),
                states.Values.Count(item => item.State == MessageState.Deferred),
                states.Values.Count(item => item.State == MessageState.Scheduled)),
            page.Counts);

        var expectedActive = states.Where(pair => pair.Key >= 300 && pair.Value.State == MessageState.Active)
            .OrderBy(pair => pair.Key).Select(pair => pair.Key).ToArray();
        var activePage = queue.Inspect(MessageState.Active, fromSequenceNumber: 300, maxMessages: 50);
        Assert.Equal(expectedActive.Take(50), activePage.Messages.Select(message => message.SequenceNumber));
        Assert.Equal(expectedActive[50], activePage.NextSequenceNumber);
        Assert.Equal(expectedActive.Take(50), queue.Peek(50, 300).Select(message => message.SequenceNumber));

        var exact = queue.Inspect(exact: true, fromSequenceNumber: 350);
        Assert.Equal(350, Assert.Single(exact.Messages).SequenceNumber);
        Assert.Equal(states[350].State, exact.Messages[0].State);
        Assert.Empty(queue.Inspect(MessageState.Active, fromSequenceNumber: 350, exact: true).Messages);
        Assert.All(lockedTokens, token => Assert.NotNull(queue.RenewLock(token)));
    }

    [Fact]
    public void Expiry_deadline_is_retained_when_store_write_fails()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var path = Path.Combine(_directory.FullName, "expiry-retry.db");
        using var queue = new MessageQueue("q", path,
            new QueueOptions { DefaultTimeToLive = TimeSpan.FromSeconds(10) }, clock);
        queue.Enqueue(MessageHelpers.New());
        using var database = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = path,
            Pooling = false
        }.ToString());
        database.Open();
        using var sql = database.CreateCommand();
        sql.CommandText = """
            CREATE TRIGGER reject_expiry BEFORE DELETE ON queue_messages BEGIN
                SELECT RAISE(ABORT, 'simulated expiry failure');
            END;
            """;
        sql.ExecuteNonQuery();

        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.Throws<SqliteException>(() => _ = queue.Count);

        sql.CommandText = "DROP TRIGGER reject_expiry;";
        sql.ExecuteNonQuery();
        Assert.Equal(0, queue.Count);
        Assert.Empty(queue.Inspect().Messages);
    }

    [Fact]
    public void Transaction_checkpoint_restores_indexes_and_deadlines()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = NewQueue(clock, new QueueOptions
        {
            LockDuration = TimeSpan.FromSeconds(30),
            DeadLetterOnExpiration = true,
        });
        var lockedSequence = queue.Enqueue(MessageHelpers.New("locked", TimeSpan.FromSeconds(20)));
        var locked = queue.Receive(ReceiveMode.PeekLock)!;
        var deferredSequence = queue.Enqueue(MessageHelpers.New("deferred", TimeSpan.FromSeconds(20)));
        var deferred = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, queue.Defer(deferred.LockToken!));
        var scheduled = queue.Schedule(MessageHelpers.New("scheduled"), clock.GetUtcNow() + TimeSpan.FromMinutes(5));
        var active = queue.Enqueue(MessageHelpers.New("active", TimeSpan.FromMinutes(20)));
        var expiring = queue.Enqueue(MessageHelpers.New("expiring", TimeSpan.FromSeconds(10)));

        var checkpoint = CaptureCheckpoint(queue);

        clock.Advance(TimeSpan.FromSeconds(5));
        Assert.NotEqual(0, queue.Enqueue(MessageHelpers.New("added")));
        Assert.Equal(SettlementResult.Success, queue.Complete(locked.LockToken!));
        Assert.NotNull(queue.RetrieveDeferred(deferredSequence, ReceiveMode.ReceiveAndDelete));
        Assert.True(queue.CancelScheduled(scheduled));

        RestoreCheckpoint(queue, checkpoint);
        Assert.Equal(new QueueCounts(2, 1, 1, 1), queue.Inspect(maxMessages: 0).Counts);
        Assert.Equal([active, expiring], queue.Peek().Select(message => message.SequenceNumber));
        Assert.NotNull(queue.RenewLock(locked.LockToken!));

        clock.Advance(TimeSpan.FromSeconds(5));
        Assert.Equal(new QueueCounts(1, 1, 1, 1), queue.Inspect(maxMessages: 0).Counts);
        Assert.Equal("expiring", Assert.Single(queue.DeadLetterQueue.Peek()).MessageId);
        Assert.Equal([active], queue.Peek().Select(message => message.SequenceNumber));

        Assert.Equal(SettlementResult.Success, queue.Complete(locked.LockToken!));
        var restoredDeferred = queue.RetrieveDeferred(deferredSequence, ReceiveMode.PeekLock)!;
        Assert.Equal(deferredSequence, restoredDeferred.SequenceNumber);
        Assert.Equal(SettlementResult.Success, queue.Complete(restoredDeferred.LockToken!));

        clock.Advance(TimeSpan.FromMinutes(5));
        Assert.Equal([scheduled, active], queue.Peek().Select(message => message.SequenceNumber));
        Assert.Equal(lockedSequence + 5, queue.Enqueue(MessageHelpers.New("after-restore")));
    }

    [Fact]
    public void Transaction_checkpoint_restores_session_indexes()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = NewQueue(clock, new QueueOptions
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(30),
        });
        queue.Enqueue(SessionMessage("a1", "A"));
        queue.Enqueue(SessionMessage("a2", "A"));
        Assert.Equal("A", queue.AcquireNextSession("owner")!.SessionId);
        Assert.True(queue.TryReceiveSession("A", "owner", ReceiveMode.PeekLock, out var locked));
        var checkpoint = CaptureCheckpoint(queue);

        Assert.Equal(SettlementResult.Success, queue.Complete(locked!.LockToken!));
        Assert.True(queue.TryReceiveSession("A", "owner", ReceiveMode.PeekLock, out var active));
        Assert.Equal("a2", active!.MessageId);
        Assert.Equal(SettlementResult.Success, queue.Defer(active.LockToken!));

        RestoreCheckpoint(queue, checkpoint);
        Assert.True(queue.ValidateSessionMessageToken("A", "owner", locked.LockToken!));
        Assert.True(queue.TryReceiveSession("A", "owner", ReceiveMode.PeekLock, out var next));
        Assert.Equal("a2", next!.MessageId);
        Assert.Equal(SettlementResult.Success, queue.Complete(locked.LockToken!));
        Assert.True(queue.ReleaseSessionLock("A", "owner"));
        Assert.Equal("A", queue.AcquireNextSession("next")!.SessionId);
        Assert.True(queue.TryReceiveSession("A", "next", ReceiveMode.ReceiveAndDelete, out var redelivered));
        Assert.Equal("a2", redelivered!.MessageId);
    }

    [Fact]
    public void Unlocked_session_positions_track_acquisitions_releases_expiries_and_restore()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = NewQueue(clock, new QueueOptions
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(10),
        });

        for (int i = 0; i < 20; i++)
        {
            queue.Enqueue(SessionMessage($"m-{i}", $"s-{i:D2}"));
        }

        // Acquire first 19 sessions explicitly, leaving only s-19 unlocked.
        for (int i = 0; i < 19; i++)
        {
            Assert.NotNull(queue.TryAcquireSession($"s-{i:D2}", $"owner-{i}"));
        }

        // AcquireNextSession should jump directly to s-19 and then return null.
        Assert.Equal("s-19", queue.AcquireNextSession("owner-19")?.SessionId);
        Assert.Null(queue.AcquireNextSession("nobody"));

        // Release s-05 (which still has an active message) -> immediately available again.
        Assert.True(queue.ReleaseSessionLock("s-05", "owner-5"));
        Assert.Equal("s-05", queue.AcquireNextSession("owner-5b")?.SessionId);
        Assert.Null(queue.AcquireNextSession("nobody"));

        // Expire all 20 locks -> earliest session s-00 is acquired first.
        clock.Advance(TimeSpan.FromSeconds(11));
        Assert.Equal("s-00", queue.AcquireNextSession("after-expiry")?.SessionId);
    }

    [Fact]
    public void Peek_for_delivery_uses_per_session_index_across_all_states()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = NewQueue(clock, new QueueOptions
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromMinutes(1),
        });

        for (int i = 0; i < 50; i++)
        {
            queue.Enqueue(SessionMessage($"other-{i}", $"other-{i}"));
        }

        long s1 = queue.Enqueue(SessionMessage("t-locked", "target"));
        long s2 = queue.Enqueue(SessionMessage("t-deferred", "target"));
        long s3 = queue.Enqueue(SessionMessage("t-active", "target"));
        long s4 = queue.Schedule(SessionMessage("t-scheduled", "target"), clock.GetUtcNow().AddMinutes(5));

        Assert.NotNull(queue.TryAcquireSession("target", "owner"));
        Assert.True(queue.TryReceiveSession("target", "owner", ReceiveMode.PeekLock, out var locked));
        Assert.Equal(s1, locked!.SequenceNumber);
        Assert.True(queue.TryReceiveSession("target", "owner", ReceiveMode.PeekLock, out var toDefer));
        Assert.Equal(s2, toDefer!.SequenceNumber);
        Assert.Equal(SettlementResult.Success, queue.Defer(toDefer.LockToken!));

        IReadOnlyList<ReceivedMessage> allTarget = queue.PeekForDelivery(10, 0, "target");
        Assert.Equal([s1, s2, s3, s4], allTarget.Select(m => m.SequenceNumber));
        Assert.Equal(
            [MessageState.Locked, MessageState.Deferred, MessageState.Active, MessageState.Scheduled],
            allTarget.Select(m => m.State));

        IReadOnlyList<ReceivedMessage> fromDeferred = queue.PeekForDelivery(10, s2, "target");
        Assert.Equal([s2, s3, s4], fromDeferred.Select(m => m.SequenceNumber));

        Assert.Empty(queue.PeekForDelivery(10, 0, "missing-session"));
    }

    [Fact]
    public async Task WaitForSessionChangeAsync_wakes_only_targeted_session_and_broadcasts_on_options_or_dispose()
    {
        using var queue = new MessageQueue("sessions", new QueueOptions { RequiresSession = true });
        Assert.NotNull(queue.TryAcquireSession("s-0", "o0"));
        Assert.NotNull(queue.TryAcquireSession("s-1", "o1"));
        Assert.NotNull(queue.TryAcquireSession("s-2", "o2"));

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        Task wait0 = queue.WaitForSessionChangeAsync("s-0", queue.GetSessionChangeVersion("s-0"), timeout: null, cts.Token);
        Task wait1 = queue.WaitForSessionChangeAsync("s-1", queue.GetSessionChangeVersion("s-1"), timeout: null, cts.Token);
        Task wait2 = queue.WaitForSessionChangeAsync("s-2", queue.GetSessionChangeVersion("s-2"), timeout: null, cts.Token);
        Assert.Equal(3, queue.WaiterCount);

        // Enqueueing to s-0 must wake ONLY s-0, leaving s-1 and s-2 asleep.
        queue.Enqueue(SessionMessage("m0", "s-0"));
        await wait0.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.False(wait1.IsCompleted);
        Assert.False(wait2.IsCompleted);
        Assert.Equal(2, queue.WaiterCount);

        // Updating session state for s-1 wakes s-1 only.
        Assert.True(queue.TrySetSessionState("s-1", "o1", [1, 2, 3]));
        await wait1.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.False(wait2.IsCompleted);
        Assert.Equal(1, queue.WaiterCount);

        // Queue options update broadcasts to remaining session waiters.
        queue.UpdateOptions(new QueueOptions { RequiresSession = true, LockDuration = TimeSpan.FromSeconds(45) });
        await wait2.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, queue.WaiterCount);

        // Disposal broadcasts to session waiters.
        Task waitDispose = queue.WaitForSessionChangeAsync("s-2", cts.Token);
        Assert.Equal(1, queue.WaiterCount);
        queue.Dispose();
        await waitDispose.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, queue.WaiterCount);
    }

    [Fact]
    public void Inspect_state_indexes_handle_empty_and_mixed_state_paging()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = NewQueue(clock, new QueueOptions { LockDuration = TimeSpan.FromHours(1) });

        for (int i = 0; i < 50; i++)
        {
            queue.Enqueue(MessageHelpers.New($"a-{i}"));
        }

        // Empty state fast-paths return empty messages with accurate counts.
        QueueSnapshot emptyLocked = queue.Inspect(MessageState.Locked);
        Assert.Empty(emptyLocked.Messages);
        Assert.Null(emptyLocked.NextSequenceNumber);
        Assert.Equal(new QueueCounts(50, 0, 0, 0), emptyLocked.Counts);

        QueueSnapshot emptyDeferred = queue.Inspect(MessageState.Deferred);
        Assert.Empty(emptyDeferred.Messages);
        QueueSnapshot emptyScheduled = queue.Inspect(MessageState.Scheduled);
        Assert.Empty(emptyScheduled.Messages);

        // Create locked, deferred, and scheduled entries and verify each state index.
        ReceivedMessage l1 = queue.Receive(ReceiveMode.PeekLock)!;
        ReceivedMessage l2 = queue.Receive(ReceiveMode.PeekLock)!;
        ReceivedMessage d1 = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, queue.Defer(d1.LockToken!));
        long sched1 = queue.Schedule(MessageHelpers.New("sched-1"), clock.GetUtcNow().AddMinutes(10));
        long sched2 = queue.Schedule(MessageHelpers.New("sched-2"), clock.GetUtcNow().AddMinutes(20));

        QueueSnapshot lockedPage = queue.Inspect(MessageState.Locked, maxMessages: 1);
        Assert.Equal([l1.SequenceNumber], lockedPage.Messages.Select(m => m.SequenceNumber));
        Assert.Equal(l2.SequenceNumber, lockedPage.NextSequenceNumber);

        QueueSnapshot deferredPage = queue.Inspect(MessageState.Deferred);
        Assert.Equal([d1.SequenceNumber], deferredPage.Messages.Select(m => m.SequenceNumber));

        QueueSnapshot scheduledPage = queue.Inspect(MessageState.Scheduled, fromSequenceNumber: sched2);
        Assert.Equal([sched2], scheduledPage.Messages.Select(m => m.SequenceNumber));
        Assert.Equal([sched1, sched2], queue.Inspect(MessageState.Scheduled).Messages.Select(m => m.SequenceNumber));
    }

    [Fact]
    public void DeleteMessages_indexed_by_enqueued_time_preserves_sequence_order_and_fast_exits()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));
        using var queue = NewQueue(clock);

        // Schedule seq 1 for t+10m, then enqueue seq 2 at t+1m, seq 3 at t+2m, seq 4 at t+15m.
        long s1 = queue.Schedule(MessageHelpers.New("s1"), clock.GetUtcNow().AddMinutes(10));
        clock.Advance(TimeSpan.FromMinutes(1));
        long s2 = queue.Enqueue(MessageHelpers.New("s2"));
        clock.Advance(TimeSpan.FromMinutes(1));
        long s3 = queue.Enqueue(MessageHelpers.New("s3"));
        clock.Advance(TimeSpan.FromMinutes(13)); // t+15m: s1 activates with EnqueuedTime = t+10m
        long s4 = queue.Enqueue(MessageHelpers.New("s4"));

        // Cutoff before earliest active message -> O(1) zero deletions.
        Assert.Equal(0, queue.DeleteMessages(10, new DateTimeOffset(2026, 6, 1, 12, 0, 30, TimeSpan.Zero)));
        Assert.Equal(4, queue.Count);

        // Cutoff at t+12m matches s1 (seq 1, t+10m), s2 (seq 2, t+1m), s3 (seq 3, t+2m) — 3 > maxMessages(2).
        // Must delete lowest sequence numbers (s1, s2), NOT earliest enqueued times (s2, s3)!
        Assert.Equal(2, queue.DeleteMessages(2, new DateTimeOffset(2026, 6, 1, 12, 12, 0, TimeSpan.Zero)));
        Assert.Equal([s3, s4], queue.Peek().Select(m => m.SequenceNumber));

        // Cutoff at t+12m now matches only s3 (1 <= maxMessages(10)) via _activeByEnqueuedTime fast path.
        Assert.Equal(1, queue.DeleteMessages(10, new DateTimeOffset(2026, 6, 1, 12, 12, 0, TimeSpan.Zero)));
        Assert.Equal([s4], queue.Peek().Select(m => m.SequenceNumber));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Transaction_checkpoint_rollback_after_dead_letter_restores_message_and_dlq(bool existingDeadLetterQueue)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = NewQueue(clock, new QueueOptions { LockDuration = TimeSpan.FromSeconds(30) });

        MessageQueue.TransactionCheckpoint? dlqCheckpoint = null;
        if (existingDeadLetterQueue)
        {
            queue.Enqueue(MessageHelpers.New("pre-existing-dlq"));
            var seed = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, queue.DeadLetter(seed.LockToken!, "seed-reason"));
            dlqCheckpoint = queue.DeadLetterQueue.CaptureTransactionCheckpoint();
        }

        var seq = queue.Enqueue(MessageHelpers.New("target"));
        var locked = queue.Receive(ReceiveMode.PeekLock)!;
        var checkpoint = queue.CaptureTransactionCheckpoint();

        Assert.Equal(SettlementResult.Success, queue.DeadLetter(locked.LockToken!, "bad-payload", "invalid schema"));
        Assert.Equal(0, queue.Inspect(maxMessages: 0).Counts.Total);
        Assert.Equal(existingDeadLetterQueue ? 2 : 1, queue.DeadLetterQueue.Inspect(maxMessages: 0).Counts.Active);

        // Restore source BEFORE DLQ to ensure DLQ entry is not aliased with source entry.
        queue.RestoreTransactionCheckpoint(checkpoint);
        if (dlqCheckpoint is not null)
        {
            queue.DeadLetterQueue.RestoreTransactionCheckpoint(dlqCheckpoint);
        }
        else
        {
            object? dlqField = typeof(MessageQueue)
                .GetField("_deadLetterQueue", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(queue);
            Assert.Null(dlqField);
        }

        var restored = Assert.Single(queue.Inspect().Messages);
        Assert.Equal(seq, restored.SequenceNumber);
        Assert.Equal(MessageState.Locked, restored.State);
        Assert.Null(restored.DeadLetterReason);
        Assert.Null(restored.DeadLetterDescription);
        Assert.NotNull(queue.RenewLock(locked.LockToken!));
        Assert.Equal(existingDeadLetterQueue ? 1 : 0, queue.DeadLetterQueue.Inspect(maxMessages: 0).Counts.Total);
        Assert.Equal(SettlementResult.Success, queue.Complete(locked.LockToken!));
        Assert.Equal(0, queue.Inspect(maxMessages: 0).Counts.Total);
    }

    [Fact]
    public void Transaction_checkpoint_rollback_restores_multi_step_in_place_mutations()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);

        // 1. Defer -> RetrieveDeferred -> Complete -> rollback
        using (var queue = NewQueue(clock, new QueueOptions { LockDuration = TimeSpan.FromSeconds(30) }))
        {
            var seq = queue.Enqueue(MessageHelpers.New("multi-step"));
            var locked = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(1, locked.DeliveryCount);

            var checkpoint = queue.CaptureTransactionCheckpoint();
            Assert.Equal(SettlementResult.Success, queue.Defer(locked.LockToken!));
            var retrieved = queue.RetrieveDeferred(seq, ReceiveMode.PeekLock)!;
            Assert.Equal(2, retrieved.DeliveryCount);
            Assert.Equal(SettlementResult.Success, queue.Complete(retrieved.LockToken!));
            Assert.Equal(0, queue.Inspect(maxMessages: 0).Counts.Total);

            queue.RestoreTransactionCheckpoint(checkpoint);
            var restored = Assert.Single(queue.Inspect().Messages);
            Assert.Equal(MessageState.Locked, restored.State);
            Assert.Equal(1, restored.DeliveryCount);
            Assert.NotNull(queue.RenewLock(locked.LockToken!));
            Assert.Equal(SettlementResult.Success, queue.Complete(locked.LockToken!));
        }

        // 2. RenewSessionLock -> rollback
        using (var sessionQueue = NewQueue(clock, new QueueOptions
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(30),
        }))
        {
            sessionQueue.Enqueue(SessionMessage("s1", "sess-a"));
            Assert.NotNull(sessionQueue.TryAcquireSession("sess-a", "owner"));
            Assert.True(sessionQueue.TryReceiveSession("sess-a", "owner", ReceiveMode.PeekLock, out var locked));
            var originalLockedUntil = locked!.LockedUntil;

            var checkpoint = sessionQueue.CaptureTransactionCheckpoint();
            clock.Advance(TimeSpan.FromSeconds(10));
            var renewedUntil = sessionQueue.RenewSessionLock("sess-a", "owner");
            Assert.NotNull(renewedUntil);
            Assert.True(renewedUntil > originalLockedUntil);
            Assert.Equal(renewedUntil, Assert.Single(sessionQueue.Inspect().Messages).LockedUntil);

            sessionQueue.RestoreTransactionCheckpoint(checkpoint);
            Assert.Equal(originalLockedUntil, Assert.Single(sessionQueue.Inspect().Messages).LockedUntil);
            Assert.True(sessionQueue.ValidateSessionMessageToken("sess-a", "owner", locked.LockToken!));
        }

        // 3. Duplicate-detection window eviction + overwrite + insert -> rollback
        var dupClock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using (var dupQueue = NewQueue(dupClock, new QueueOptions
        {
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(10),
        }))
        {
            for (int i = 0; i < 5; i++)
            {
                Assert.True(dupQueue.Enqueue(MessageHelpers.New($"exp-{i}")) > 0);
            }

            dupClock.Advance(TimeSpan.FromSeconds(5));
            Assert.True(dupQueue.Enqueue(MessageHelpers.New("live")) > 0);
            dupClock.Advance(TimeSpan.FromSeconds(5)); // exp-0..4 are now expired in heap, live expires at +15s

            var checkpoint = dupQueue.CaptureTransactionCheckpoint();
            Assert.True(dupQueue.Enqueue(MessageHelpers.New("new-msg")) > 0);
            Assert.True(dupQueue.Enqueue(MessageHelpers.New("exp-0")) > 0); // re-inserted with expiry +20s

            dupQueue.RestoreTransactionCheckpoint(checkpoint);
            Assert.Equal(0, dupQueue.Enqueue(MessageHelpers.New("live")));
            Assert.True(dupQueue.Enqueue(MessageHelpers.New("new-msg")) > 0);
            Assert.True(dupQueue.Enqueue(MessageHelpers.New("exp-0")) > 0);
            dupClock.Advance(TimeSpan.FromSeconds(5));
            Assert.True(dupQueue.Enqueue(MessageHelpers.New("live")) > 0);
        }
    }

    [Fact]
    public void Transaction_checkpoint_dispose_clears_active_checkpoints_and_bounds_allocation()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var queue = NewQueue(clock, new QueueOptions
        {
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromHours(1),
        });

        for (int i = 0; i < 20_000; i++)
        {
            queue.Enqueue(MessageHelpers.New($"seed-{i}"));
        }

        // Warm up JIT and steady-state structures.
        using (queue.CaptureTransactionCheckpoint())
        {
            queue.Enqueue(MessageHelpers.New("warmup"));
        }

        var message = MessageHelpers.New("tx-msg");
        long before = GC.GetAllocatedBytesForCurrentThread();
        const int iterations = 10;
        for (int i = 0; i < iterations; i++)
        {
            using var cp = queue.CaptureTransactionCheckpoint();
            queue.Enqueue(new Message { Payload = message.Payload, MessageId = $"tx-{i}" });
        }

        long allocatedPerOp = (GC.GetAllocatedBytesForCurrentThread() - before) / iterations;
        Assert.InRange(allocatedPerOp, 1, 16 * 1024);

        object? queueActive = typeof(MessageQueue)
            .GetField("_activeCheckpoints", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(queue);
        object? dupActive = typeof(DuplicateHistory)
            .GetField("_activeCheckpoints", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(queue.DuplicateHistory);
        Assert.Null(queueActive);
        Assert.Null(dupActive);
    }

    private static object CaptureCheckpoint(MessageQueue queue)
    {
        var method = typeof(MessageQueue).GetMethod("CaptureTransactionCheckpoint", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("CaptureTransactionCheckpoint was not found.");
        return method.Invoke(queue, null) ?? throw new InvalidOperationException("No checkpoint was captured.");
    }

    private static void RestoreCheckpoint(MessageQueue queue, object checkpoint)
    {
        var method = typeof(MessageQueue).GetMethod("RestoreTransactionCheckpoint", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("RestoreTransactionCheckpoint was not found.");
        method.Invoke(queue, [checkpoint]);
    }
}
