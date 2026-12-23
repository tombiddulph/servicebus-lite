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
