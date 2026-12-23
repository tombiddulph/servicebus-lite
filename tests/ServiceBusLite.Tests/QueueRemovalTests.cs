using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class QueueRemovalTests : IDisposable
{
    private readonly FakeTimeProvider _clock = new(DateTimeOffset.UtcNow);
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("servicebus-lite-");
    private string Database => Path.Combine(_directory.FullName, "queues.db");

    public void Dispose() => _directory.Delete(recursive: true);

    private MessageQueue Open(bool durable, string name = "topic/Subscriptions/a")
    {
        var options = new QueueOptions { DeadLetterOnExpiration = true };
        return durable ? new(name, Database, options, _clock) : new(name, options, _clock);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Only_unchanged_previewed_deliveries_are_removed(bool durable)
    {
        using var queue = Open(durable);
        var deferred = queue.Enqueue(MessageHelpers.New());
        queue.Defer(queue.Receive(ReceiveMode.PeekLock)!.LockToken!);
        var locked = queue.Enqueue(MessageHelpers.New());
        var firstLock = queue.Receive(ReceiveMode.PeekLock)!;
        var scheduled = queue.Schedule(MessageHelpers.New(), _clock.Start.AddSeconds(5));
        var abandoned = queue.Enqueue(MessageHelpers.New());
        var acquired = queue.Enqueue(MessageHelpers.New());
        var expired = queue.Enqueue(MessageHelpers.New(ttl: TimeSpan.FromSeconds(5)));
        var selected = queue.Enqueue(MessageHelpers.New());
        var excluded = queue.Enqueue(MessageHelpers.New());
        long[] ids = [deferred, locked, scheduled, abandoned, acquired, expired, selected, excluded + 1];
        var preview = queue.PreviewRemoval(ids);
        Assert.Equal([abandoned, acquired, expired, selected], preview.Eligible);
        Assert.Equal([deferred, locked, scheduled], preview.Skipped);
        Assert.Equal([excluded + 1], preview.Stale);

        ids[6] = excluded;
        var secondLock = queue.Receive(ReceiveMode.PeekLock)!;
        var live = queue.Receive(ReceiveMode.PeekLock)!;
        queue.Abandon(firstLock.LockToken!);
        queue.Abandon(secondLock.LockToken!);
        var arrived = queue.Enqueue(MessageHelpers.New());
        _clock.Advance(TimeSpan.FromSeconds(5));

        var result = queue.RemoveAvailable(preview);
        Assert.Equal([selected], result.Removed);
        Assert.Equal([deferred, locked, scheduled, abandoned, acquired, expired], result.Skipped);
        Assert.Equal([arrived], result.Stale);
        Assert.Equal([locked, scheduled, abandoned, excluded, arrived], queue.Peek().Select(m => m.SequenceNumber));
        Assert.Single(queue.DeadLetterQueue.Peek());
        Assert.Equal(SettlementResult.Success, queue.Complete(live.LockToken!));
        Assert.NotNull(queue.RetrieveDeferred(deferred, ReceiveMode.ReceiveAndDelete));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Main_and_dead_letters_are_independent_and_preserve_sequence_allocation(bool durable)
    {
        using var queue = Open(durable);
        using var sibling = Open(durable, "topic/Subscriptions/b");
        sibling.Enqueue(MessageHelpers.New());
        for (var i = 0; i < 2; i++)
        {
            queue.Enqueue(MessageHelpers.New());
            queue.DeadLetter(queue.Receive(ReceiveMode.PeekLock)!.LockToken!, "bad");
        }
        var dead = queue.DeadLetterQueue;
        var preview = dead.PreviewRemoval([1, 2]);
        var main = queue.Enqueue(MessageHelpers.New());
        Assert.Equal([1L, 2L], queue.RemoveAvailable(preview).Stale);
        Assert.Equal([1L, 2L], sibling.RemoveAvailable(preview).Stale);
        Assert.Equal([main], queue.RemoveAvailable(queue.PreviewRemoval([main])).Removed);
        var delivery = dead.Receive(ReceiveMode.PeekLock)!;
        var result = dead.RemoveAvailable(preview);
        Assert.Equal([2L], result.Removed);
        Assert.Equal([1L], result.Skipped);
        Assert.Empty(queue.Peek());
        Assert.Equal(1, sibling.Count);

        void Verify(MessageQueue current)
        {
            Assert.Empty(current.Peek());
            Assert.Equal(SettlementResult.Success, current.DeadLetterQueue.Complete(delivery.LockToken!));
            Assert.Equal(main + 1, current.Enqueue(MessageHelpers.New()));
            current.DeadLetter(current.Receive(ReceiveMode.PeekLock)!.LockToken!, "bad");
            Assert.Equal(3, Assert.Single(current.DeadLetterQueue.Peek()).SequenceNumber);
        }
        if (durable)
        {
            queue.Dispose();
            sibling.Dispose();
            using var reopened = Open(true);
            using var other = Open(true, "topic/Subscriptions/b");
            Assert.Equal(1, other.Count);
            Verify(reopened);
        }
        else
        {
            Verify(queue);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Replacement_and_disposal_invalidate_confirmation(bool durable)
    {
        using var original = Open(durable);
        original.Enqueue(MessageHelpers.New());
        var preview = original.PreviewRemoval([1]);
        original.Dispose();
        using var replacement = Open(durable);
        if (!durable)
        {
            replacement.Enqueue(MessageHelpers.New());
        }

        Assert.Equal([1L], original.RemoveAvailable(preview).Stale);
        Assert.Equal([1L], replacement.RemoveAvailable(preview).Stale);
        Assert.Equal(1, replacement.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Cancellation_stops_before_the_next_batch_and_never_undoes_progress(bool durable)
    {
        using var queue = Open(durable);
        var ids = Enumerable.Range(0, MessageQueue.MaxRemovalBatchSize + 1)
            .Select(_ => queue.Enqueue(MessageHelpers.New())).ToArray();
        Assert.Throws<ArgumentOutOfRangeException>(() => queue.PreviewRemoval(ids));
        Assert.Throws<ArgumentOutOfRangeException>(() => queue.PreviewRemoval([]));
        Assert.Throws<ArgumentException>(() => queue.PreviewRemoval([1, 1]));
        Assert.Throws<ArgumentException>(() => queue.PreviewRemoval([0]));
        var first = queue.PreviewRemoval(ids[..^1]);
        var last = queue.PreviewRemoval([ids[^1]]);
        Assert.Equal(ids[..^1], queue.RemoveAvailable(first).Removed);
        Assert.Throws<OperationCanceledException>(() => queue.RemoveAvailable(last, new CancellationToken(true)));
        Assert.Equal(ids[..^1], queue.RemoveAvailable(first).Stale);
        Assert.Equal(ids[^1], Assert.Single(queue.Peek()).SequenceNumber);
    }

    [Fact]
    public void Sqlite_rechecks_the_stored_delivery_even_when_the_local_snapshot_is_older()
    {
        using var queue = Open(true);
        queue.Enqueue(MessageHelpers.New());
        queue.Enqueue(MessageHelpers.New());
        var preview = queue.PreviewRemoval([1, 2]);
        using var receiver = Open(true);
        var delivery = receiver.Receive(ReceiveMode.PeekLock)!;

        var result = queue.RemoveAvailable(preview);
        Assert.Equal([1L], result.Stale);
        Assert.Equal([2L], result.Removed);
        using var reopened = Open(true);
        Assert.Equal(SettlementResult.Success, reopened.Complete(delivery.LockToken!));
        Assert.Empty(reopened.Peek());
    }

    [Fact]
    public void Failed_commit_rolls_back_the_entire_batch_in_memory_and_on_disk()
    {
        using (var queue = Open(true))
        {
            queue.Enqueue(MessageHelpers.New());
            queue.Enqueue(MessageHelpers.New());
            var preview = queue.PreviewRemoval([1, 2]);
            // A deferred constraint lets both DELETE statements succeed and fails at COMMIT.
            using var connection = new SqliteConnection($"Data Source={Database};Pooling=False");
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = """
                CREATE TABLE pinned (
                    name TEXT, number INTEGER,
                    FOREIGN KEY (name, number) REFERENCES queue_messages(queue_name, sequence_number)
                        DEFERRABLE INITIALLY DEFERRED
                );
                INSERT INTO pinned SELECT queue_name, sequence_number FROM queue_messages WHERE sequence_number = 2;
                """;
            command.ExecuteNonQuery();
            Assert.Throws<SqliteException>(() => queue.RemoveAvailable(preview));
            Assert.Equal([1L, 2L], queue.Peek().Select(m => m.SequenceNumber));
        }
        using var reopened = Open(true);
        Assert.Equal([1L, 2L], reopened.Peek().Select(m => m.SequenceNumber));
    }
}
