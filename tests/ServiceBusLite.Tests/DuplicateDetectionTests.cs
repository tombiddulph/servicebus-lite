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
