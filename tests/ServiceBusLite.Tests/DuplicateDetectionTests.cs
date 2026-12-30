using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class DuplicateDetectionTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), $"servicebus-lite-{Guid.NewGuid():N}");

    public DuplicateDetectionTests()
    {
        Directory.CreateDirectory(_directory);
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private static QueueOptions Detecting(TimeSpan? window = null) => new()
    {
        RequiresDuplicateDetection = true,
        DuplicateDetectionHistoryTimeWindow = window ?? TimeSpan.FromMinutes(10)
    };

    private string DatabasePath => Path.Combine(_directory, "queues.db");

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void Rejected_forwarded_move_does_not_poison_intermediate_history(bool durable, bool reroute)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var store = durable ? new SqliteQueueStore(DatabasePath) : null;
        using var source = new MessageQueue("a", null, store, null, timeProvider: clock);
        using var gate = new MessageQueue("b", Detecting(), store, null, timeProvider: clock);
        using var target = new MessageQueue("c", Detecting(TimeSpan.FromMinutes(1)), store, null, timeProvider: clock);
        using var open = new MessageQueue("d", null, store, null, timeProvider: clock);
        Assert.True(target.Enqueue(MessageHelpers.New("m1")) > 0);
        Assert.True(source.Enqueue(MessageHelpers.New("m1")) > 0);
        source.UpdateOptions(new QueueOptions { ForwardTo = "b" });
        var destination = target;
        source.Forwarder = (_, message, scheduled, _) =>
            [(destination, destination.AppendDuplicateCheck(gate.AppendDuplicateCheck(message)), scheduled)];

        Assert.Equal(0, source.DrainForwarding());
        Assert.Equal(1, source.Count);
        if (reroute)
        {
            destination = open;
        }
        else
        {
            clock.Advance(TimeSpan.FromMinutes(2));
        }
        Assert.Equal(1, source.DrainForwarding());
        Assert.Equal(0, source.Count);
        Assert.Equal(reroute ? 1 : 2, destination.Count);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void Rejected_dead_letter_move_does_not_poison_intermediate_history(bool durable, bool reroute)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var store = durable ? new SqliteQueueStore(DatabasePath) : null;
        using var source = new MessageQueue("a", new QueueOptions { ForwardDeadLetteredMessagesTo = "b" }, store, null, timeProvider: clock);
        using var gate = new MessageQueue("b", Detecting(), store, null, timeProvider: clock);
        using var target = new MessageQueue("c", Detecting(TimeSpan.FromMinutes(1)), store, null, timeProvider: clock);
        using var open = new MessageQueue("d", null, store, null, timeProvider: clock);
        Assert.True(target.Enqueue(MessageHelpers.New("m1")) > 0);
        source.DeadLetterForwarder = (_, message, _, _, _) =>
            [(target, target.AppendDuplicateCheck(gate.AppendDuplicateCheck(message)), null)];
        Assert.True(source.Enqueue(MessageHelpers.New("m1")) > 0);
        var received = source.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, source.DeadLetter(received.LockToken!, "test"));
        Assert.Equal(1, source.DeadLetterQueue.Count);
        var destination = reroute ? open : target;
        if (!reroute)
        {
            clock.Advance(TimeSpan.FromMinutes(2));
        }
        gate.UpdateOptions(new QueueOptions { RequiresDuplicateDetection = true, DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10), ForwardTo = "destination" });
        gate.Forwarder = (_, message, scheduled, _) => [(destination, destination.AppendDuplicateCheck(message), scheduled)];
        Assert.True(MessageQueue.EnqueueBatch([(gate, MessageHelpers.New("m1"), null)])[0] > 0);
        Assert.Equal(reroute ? 1 : 2, destination.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Successful_branch_commits_intermediate_history(bool durable)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var store = durable ? new SqliteQueueStore(DatabasePath) : null;
        using var source = new MessageQueue("a", null, store, null, timeProvider: clock);
        using var gate = new MessageQueue("b", Detecting(), store, null, timeProvider: clock);
        using var duplicate = new MessageQueue("c", Detecting(), store, null, timeProvider: clock);
        using var open = new MessageQueue("d", null, store, null, timeProvider: clock);
        Assert.True(duplicate.Enqueue(MessageHelpers.New("m1")) > 0);
        Assert.True(source.Enqueue(MessageHelpers.New("m1")) > 0);
        source.UpdateOptions(new QueueOptions { ForwardTo = "b" });
        source.Forwarder = (_, message, scheduled, _) =>
        {
            var intermediate = gate.AppendDuplicateCheck(message);
            return [(duplicate, duplicate.AppendDuplicateCheck(intermediate), scheduled), (open, intermediate, scheduled)];
        };
        Assert.Equal(1, source.DrainForwarding());
        Assert.Equal(0, source.Count);
        Assert.Equal(1, duplicate.Count);
        Assert.Equal(1, open.Count);
        Assert.Equal(0, gate.Enqueue(MessageHelpers.New("m1")));
    }

    [Fact]
    public void Revert_evicts_restored_expired_entry_after_intervening_drain()
    {
        var history = new DuplicateHistory();
        var t0 = DateTimeOffset.UnixEpoch;
        for (int i = 0; i < 20; i++)
        {
            Assert.True(history.TryAccept("q", $"expired-{i}", t0, t0.AddSeconds(1)));
        }

        Assert.True(history.TryAccept("q", "target", t0, t0.AddSeconds(2)));
        var now = t0.AddSeconds(3);
        var replacement = now.AddMinutes(5);
        Assert.True(history.TryAccept("q", "target", now, replacement, out var previous));
        Assert.Equal(t0.AddSeconds(2), previous);

        // Drain the remaining initial heap records while the replacement is active.
        Assert.True(history.TryAccept("q", "intervening", now, replacement));
        history.Revert("q", "target", replacement, previous);

        Assert.True(history.TryAccept("q", "after-revert", now, replacement));
        Assert.DoesNotContain(("q", "target"), history.Capture().Entries.Keys);
    }

    [Fact]
    public void History_prunes_out_of_order_expiries_and_rebuilds_after_clear_and_restore()
    {
        var history = new DuplicateHistory();
        var now = DateTimeOffset.UnixEpoch;
        var early = now.AddSeconds(1);
        var late = now.AddMinutes(1);
        Assert.True(history.TryAccept("a", "id", now, late));
        Assert.True(history.TryAccept("b", "id", now, early));
        var snapshot = history.Capture();

        history.Clear();
        Assert.True(history.TryAccept("a", "id", now, early));
        history.Restore(snapshot);
        Assert.True(history.TryAccept("b", "other", early, late));
        Assert.DoesNotContain(("b", "id"), history.Capture().Entries.Keys);
        Assert.False(history.TryAccept("a", "id", early, late));
        Assert.True(history.TryAccept("b", "id", early, late.AddMinutes(1)));
        Assert.True(history.TryAccept("a", "id", late, late.AddMinutes(1)));
        Assert.False(history.TryAccept("b", "id", late, late.AddMinutes(1)));
        Assert.Equal(early, snapshot.Entries[("b", "id")]);
    }

    [Fact]
    public void Reuse_at_expiry_survives_later_eviction_of_the_old_record()
    {
        var history = new DuplicateHistory();
        var now = DateTimeOffset.UnixEpoch;
        for (int i = 0; i < 100; i++)
        {
            Assert.True(history.TryAccept("q", $"early-{i}", now, now.AddSeconds(1)));
        }
        var boundary = now.AddSeconds(2);
        var later = now.AddMinutes(1);
        Assert.True(history.TryAccept("q", "reuse", now, boundary));
        Assert.True(history.TryAccept("q", "reuse", boundary, later));
        Assert.True(history.Capture().Entries.Count > 1);
        for (int i = 0; i < 100; i++)
        {
            Assert.False(history.TryAccept("q", "reuse", boundary, later));
        }
        Assert.Single(history.Capture().Entries);
    }

    [Fact]
    public void Rollback_restores_the_original_duplicate_expiry()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var queue = new MessageQueue("q", Detecting(TimeSpan.FromSeconds(10)), clock);
        queue.Enqueue(MessageHelpers.New("original"));
        var checkpoint = queue.CaptureTransactionCheckpoint();
        clock.Advance(TimeSpan.FromSeconds(5));
        queue.Enqueue(MessageHelpers.New("rolled-back"));
        queue.RestoreTransactionCheckpoint(checkpoint);
        Assert.True(queue.Enqueue(MessageHelpers.New("rolled-back")) > 0);
        Assert.Equal(0, queue.Enqueue(MessageHelpers.New("original")));
        clock.Advance(TimeSpan.FromSeconds(5));
        Assert.True(queue.Enqueue(MessageHelpers.New("original")) > 0);
        Assert.Equal(0, queue.Enqueue(MessageHelpers.New("rolled-back")));
    }

    [Fact]
    public void Memory_queue_drops_duplicate_ids_until_the_window_expires()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        using var queue = new MessageQueue("orders", Detecting(TimeSpan.FromSeconds(10)), clock);

        Assert.True(queue.Enqueue(MessageHelpers.New("same")) > 0);
        Assert.Equal(0, queue.Enqueue(MessageHelpers.New("same")));
        Assert.True(queue.Enqueue(MessageHelpers.New("other")) > 0);
        Assert.Equal(2, queue.Count);

        clock.Advance(TimeSpan.FromSeconds(10) - TimeSpan.FromTicks(1));
        Assert.Equal(0, queue.Enqueue(MessageHelpers.New("same")));

        clock.Advance(TimeSpan.FromTicks(1));
        Assert.True(queue.Enqueue(MessageHelpers.New("same")) > 0);
        Assert.Equal(3, queue.Count);
    }

    [Fact]
    public void Disabled_detection_and_missing_ids_are_not_deduplicated()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        using var disabled = new MessageQueue("disabled", timeProvider: clock);
        Assert.True(disabled.Enqueue(MessageHelpers.New("same")) > 0);
        Assert.True(disabled.Enqueue(MessageHelpers.New("same")) > 0);

        using var detecting = new MessageQueue("detecting", Detecting(), clock);
        Assert.True(detecting.Enqueue(MessageHelpers.New()) > 0);
        Assert.True(detecting.Enqueue(MessageHelpers.New()) > 0);
        Assert.Equal(2, detecting.Count);
    }

    [Fact]
    public void Durable_queue_remembers_duplicates_across_reopen_and_releases_expired_ids()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        using (var queue = new MessageQueue("orders", DatabasePath, Detecting(TimeSpan.FromSeconds(20)), clock))
        {
            Assert.True(queue.Enqueue(MessageHelpers.New("same")) > 0);
            Assert.Equal(0, queue.Enqueue(MessageHelpers.New("same")));
        }

        using (var queue = new MessageQueue("orders", DatabasePath, Detecting(TimeSpan.FromSeconds(20)), clock))
        {
            Assert.Equal(0, queue.Enqueue(MessageHelpers.New("same")));
            Assert.True(queue.Enqueue(MessageHelpers.New("other")) > 0);
            Assert.Equal(2, queue.Count);

            clock.Advance(TimeSpan.FromSeconds(20));
            Assert.True(queue.Enqueue(MessageHelpers.New("same")) > 0);
            Assert.Equal(3, queue.Count);
        }
    }

    [Fact]
    public void Failed_durable_insert_rolls_back_duplicate_history()
    {
        using var queue = new MessageQueue("orders", DatabasePath, Detecting(), new FakeTimeProvider(DateTimeOffset.UtcNow));
        using var database = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = DatabasePath,
            Pooling = false
        }.ToString());
        database.Open();
        using var sql = database.CreateCommand();
        sql.CommandText = """
            CREATE TRIGGER reject_fail BEFORE INSERT ON queue_messages
            WHEN NEW.message_id = 'fail'
            BEGIN SELECT RAISE(ABORT, 'failed'); END;
            """;
        sql.ExecuteNonQuery();

        Assert.Throws<SqliteException>(() => queue.Enqueue(MessageHelpers.New("fail")));

        sql.CommandText = "SELECT COUNT(*) FROM duplicate_history;";
        Assert.Equal(0L, sql.ExecuteScalar());
        sql.CommandText = "DROP TRIGGER reject_fail;";
        sql.ExecuteNonQuery();

        Assert.True(queue.Enqueue(MessageHelpers.New("fail")) > 0);
        Assert.Equal(0, queue.Enqueue(MessageHelpers.New("fail")));
    }
}
