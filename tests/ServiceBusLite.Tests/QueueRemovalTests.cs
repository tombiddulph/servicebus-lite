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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DeleteMessages_respects_cutoff_limit_state_and_sequence_order(bool durable)
    {
        using var queue = Open(durable);
        var deferred = queue.Enqueue(MessageHelpers.New());
        queue.Defer(queue.Receive(ReceiveMode.PeekLock)!.LockToken!);

        var locked = queue.Enqueue(MessageHelpers.New());
        var held = queue.Receive(ReceiveMode.PeekLock)!;

        var scheduled = queue.Schedule(MessageHelpers.New(), _clock.Start.AddMinutes(5));

        var firstActive = queue.Enqueue(MessageHelpers.New());
        _clock.Advance(TimeSpan.FromSeconds(1));
        var secondActive = queue.Enqueue(MessageHelpers.New());
        _clock.Advance(TimeSpan.FromSeconds(1));
        var cutoff = _clock.GetUtcNow();
        var atCutoff = queue.Enqueue(MessageHelpers.New());
        _clock.Advance(TimeSpan.FromSeconds(1));
        var afterCutoff = queue.Enqueue(MessageHelpers.New());

        // Capped at 1: deletes earliest eligible active message first.
        Assert.Equal(1, queue.DeleteMessages(1, cutoff));
        Assert.Equal([secondActive, atCutoff, afterCutoff], queue.Peek().Select(m => m.SequenceNumber));

        // Asking for more than remaining eligible deletes only secondActive (< cutoff, strict).
        Assert.Equal(1, queue.DeleteMessages(10, cutoff));
        Assert.Equal([atCutoff, afterCutoff], queue.Peek().Select(m => m.SequenceNumber));

        // Nothing else before cutoff.
        Assert.Equal(0, queue.DeleteMessages(10, cutoff));
        Assert.NotEqual(firstActive, atCutoff);

        // Locked, deferred, scheduled, and cutoff/newer messages are untouched.
        void Verify(MessageQueue current)
        {
            Assert.Equal([atCutoff, afterCutoff], current.Peek().Select(m => m.SequenceNumber));
            Assert.Single(current.Inspect(MessageState.Locked).Messages, m => m.SequenceNumber == locked);
            Assert.Single(current.Inspect(MessageState.Deferred).Messages, m => m.SequenceNumber == deferred);
            Assert.Single(current.Inspect(MessageState.Scheduled).Messages, m => m.SequenceNumber == scheduled);
            Assert.Equal(SettlementResult.Success, current.Complete(held.LockToken!));
            Assert.NotNull(current.RetrieveDeferred(deferred, ReceiveMode.ReceiveAndDelete));
        }

        if (durable)
        {
            queue.Dispose();
            using var reopened = Open(true);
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
    public void DeleteMessages_works_on_dlq_and_processes_due_work(bool durable)
    {
        using var queue = Open(durable);
        var dueSchedule = queue.Schedule(MessageHelpers.New(), _clock.Start.AddSeconds(5));
        var poisoned = queue.Enqueue(MessageHelpers.New());
        queue.DeadLetter(queue.Receive(ReceiveMode.PeekLock)!.LockToken!, "bad");
        var expiring = queue.Enqueue(MessageHelpers.New(ttl: TimeSpan.FromSeconds(5)));
        _clock.Advance(TimeSpan.FromSeconds(5));

        // dead.DeleteMessages calls ProcessDue (including parent), so expiring moves to the DLQ and is deleted with poisoned.
        var dead = queue.DeadLetterQueue;
        Assert.Equal(2, dead.DeleteMessages(10, _clock.GetUtcNow().AddSeconds(1)));
        Assert.Empty(dead.Peek());

        // dueSchedule was activated by ProcessDue and is now deleted as an active message.
        Assert.Equal(1, queue.DeleteMessages(10, _clock.GetUtcNow().AddSeconds(1)));
        Assert.Empty(queue.Peek());
        Assert.NotEqual(poisoned, dueSchedule);
        Assert.NotEqual(expiring, dueSchedule);

        if (durable)
        {
            queue.Dispose();
            using var reopened = Open(true);
            Assert.Empty(reopened.Peek());
            Assert.Empty(reopened.DeadLetterQueue.Peek());
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DeleteMessages_validates_arguments_and_session_scope(bool durable)
    {
        var options = new QueueOptions { RequiresSession = true };
        using var queue = durable
            ? new MessageQueue("sessions", Database, options, _clock)
            : new MessageQueue("sessions", options, _clock);
        Assert.Throws<ArgumentOutOfRangeException>(() => queue.DeleteMessages(0, _clock.GetUtcNow()));
        Assert.Throws<ArgumentOutOfRangeException>(() => queue.DeleteMessages(-1, _clock.GetUtcNow()));
        Assert.Throws<InvalidOperationException>(() => queue.DeleteMessages(1, _clock.GetUtcNow()));

        queue.Enqueue(new Message { Payload = "x"u8.ToArray(), SessionId = "a" });
        queue.Enqueue(new Message { Payload = "x"u8.ToArray(), SessionId = "a" });
        queue.Enqueue(new Message { Payload = "x"u8.ToArray(), SessionId = "b" });

        Assert.False(queue.TryDeleteSessionMessages("a", "owner-a", 10, _clock.GetUtcNow().AddSeconds(1), out int rejected));
        Assert.Equal(0, rejected);

        Assert.NotNull(queue.TryAcquireSession("a", "owner-a"));
        Assert.False(queue.TryDeleteSessionMessages("a", "wrong-owner", 10, _clock.GetUtcNow().AddSeconds(1), out rejected));
        Assert.Equal(0, rejected);

        Assert.True(queue.TryDeleteSessionMessages("a", "owner-a", 1, _clock.GetUtcNow().AddSeconds(1), out int deleted));
        Assert.Equal(1, deleted);
        Assert.Single(queue.Peek(sessionId: "a"));
        Assert.Single(queue.Peek(sessionId: "b"));

        if (durable)
        {
            queue.Dispose();
            using var reopened = new MessageQueue("sessions", Database, options, _clock);
            Assert.Single(reopened.Peek(sessionId: "a"));
            Assert.Single(reopened.Peek(sessionId: "b"));
        }
    }
}
