using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public class DurableMessageQueueTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), $"servicebus-lite-{Guid.NewGuid():N}");

    public DurableMessageQueueTests()
    {
        Directory.CreateDirectory(_directory);
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }

        GC.SuppressFinalize(this);
    }

    private MessageQueue NewQueue(string name = "q", QueueOptions? options = null, TimeProvider? time = null) =>
        new(name, Path.Combine(_directory, "queues.db"), options, time);

    [Fact]
    public void Reopen_restores_enqueued_messages_in_order()
    {
        long first;
        long second;
        using (var q = NewQueue())
        {
            first = q.Enqueue(MessageHelpers.New("a"));
            second = q.Enqueue(MessageHelpers.New("b"));
        }

        using (var q = NewQueue())
        {
            Assert.Equal(2, q.Count);
            Assert.Equal(first, q.Receive(ReceiveMode.ReceiveAndDelete)!.SequenceNumber);
            Assert.Equal(second, q.Receive(ReceiveMode.ReceiveAndDelete)!.SequenceNumber);
            Assert.Equal(0, q.Count);
        }
    }

    [Fact]
    public void Reopen_keeps_completed_message_removed()
    {
        using (var q = NewQueue())
        {
            q.Enqueue(MessageHelpers.New());
            var msg = q.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, q.Complete(msg.LockToken!));
        }

        using (var q = NewQueue())
        {
            Assert.Equal(0, q.Count);
        }
    }

    [Fact]
    public void Deferred_batch_retrieval_is_atomic_and_persisted()
    {
        long first;
        long second;
        using (var q = NewQueue())
        {
            first = q.Enqueue(MessageHelpers.New("first"));
            second = q.Enqueue(MessageHelpers.New("second"));
            q.Defer(q.Receive(ReceiveMode.PeekLock)!.LockToken!);
            q.Defer(q.Receive(ReceiveMode.PeekLock)!.LockToken!);

            Assert.Empty(q.RetrieveDeferred([first, long.MaxValue], ReceiveMode.PeekLock));
        }

        string[] tokens;
        using (var q = NewQueue())
        {
            var received = q.RetrieveDeferred([second, first], ReceiveMode.PeekLock);
            Assert.Equal([second, first], received.Select(message => message.SequenceNumber));
            tokens = [.. received.Select(message => message.LockToken!)];
        }

        using (var q = NewQueue())
        {
            foreach (var token in tokens)
            {
                Assert.Equal(SettlementResult.Success, q.Complete(token));
            }
        }
    }

    [Fact]
    public void Deferred_receive_and_delete_batch_is_persisted_atomically()
    {
        using (var q = NewQueue())
        {
            var sequences = new[] { q.Enqueue(MessageHelpers.New()), q.Enqueue(MessageHelpers.New()) };
            foreach (var sequence in sequences)
            {
                q.Defer(q.Receive(ReceiveMode.PeekLock)!.LockToken!);
            }

            Assert.Equal(2, q.RetrieveDeferred(sequences, ReceiveMode.ReceiveAndDelete).Count);
        }

        using (var q = NewQueue())
        {
            Assert.Equal(0, q.Count);
        }
    }

    [Fact]
    public void Reopen_restores_lock_and_token_so_complete_still_works()
    {
        string token;
        using (var q = NewQueue())
        {
            q.Enqueue(MessageHelpers.New());
            token = q.Receive(ReceiveMode.PeekLock)!.LockToken!;
        }

        using (var q = NewQueue())
        {
            Assert.Equal(0, q.Count); // still locked
            Assert.Equal(SettlementResult.Success, q.Complete(token));
            Assert.Equal(0, q.Count);
        }
    }

    [Fact]
    public void Reopen_restores_scheduled_message_and_activates_at_due_time()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var due = clock.GetUtcNow() + TimeSpan.FromMinutes(5);
        long sequence;
        using (var q = NewQueue(time: clock))
        {
            sequence = q.Schedule(MessageHelpers.New(), due);
            Assert.Null(q.Receive(ReceiveMode.ReceiveAndDelete));
        }

        using (var q = NewQueue(time: clock))
        {
            Assert.Null(q.Receive(ReceiveMode.ReceiveAndDelete)); // still not due
            clock.Advance(TimeSpan.FromMinutes(5));
            Assert.Equal(sequence, q.Receive(ReceiveMode.ReceiveAndDelete)!.SequenceNumber);
        }
    }

    [Fact]
    public void Reopen_restores_dead_lettered_message_with_reason()
    {
        using (var q = NewQueue())
        {
            q.Enqueue(MessageHelpers.New());
            var msg = q.Receive(ReceiveMode.PeekLock)!;
            q.DeadLetter(msg.LockToken!, "poison", "bad body");
        }

        using (var q = NewQueue())
        {
            Assert.Equal(0, q.Count);
            Assert.Equal(1, q.DeadLetterQueue.Count);
            var dlq = q.DeadLetterQueue.Receive(ReceiveMode.ReceiveAndDelete)!;
            Assert.Equal("poison", dlq.DeadLetterReason);
            Assert.Equal("bad body", dlq.DeadLetterDescription);
        }
    }

    [Fact]
    public void Multiple_queues_in_one_file_are_isolated()
    {
        using (var a = NewQueue("a"))
        using (var b = NewQueue("b"))
        {
            a.Enqueue(MessageHelpers.New("a1"));
            b.Enqueue(MessageHelpers.New("b1"));
        }

        using (var a = NewQueue("a"))
        using (var b = NewQueue("b"))
        {
            Assert.Equal(1, a.Count);
            Assert.Equal(1, b.Count);
            Assert.Equal("a1", a.Receive(ReceiveMode.ReceiveAndDelete)!.MessageId);
            Assert.Equal("b1", b.Receive(ReceiveMode.ReceiveAndDelete)!.MessageId);
        }
    }

    [Fact]
    public void Reopen_round_trips_payload_headers_and_user_properties()
    {
        var message = new Message
        {
            Payload = [1, 2, 3],
            MessageId = "id",
            ContentType = "application/octet-stream",
            CorrelationId = "corr",
            Subject = "subj",
            PartitionKey = "pk",
            UserProperties = new Dictionary<string, object?>
            {
                ["text"] = "hello",
                ["count"] = 42,
                ["flag"] = true,
                ["bytes"] = new byte[] { 4, 5 },
            },
        };
        using (var q = NewQueue())
        {
            q.Enqueue(message);
        }

        using (var q = NewQueue())
        {
            var received = q.Receive(ReceiveMode.ReceiveAndDelete)!;
            Assert.Equal(new byte[] { 1, 2, 3 }, received.Payload);
            Assert.Equal("id", received.MessageId);
            Assert.Equal("application/octet-stream", received.ContentType);
            Assert.Equal("corr", received.CorrelationId);
            Assert.Equal("subj", received.Subject);
            Assert.Equal("pk", received.PartitionKey);
            Assert.Equal("hello", received.UserProperties["text"]);
            Assert.Equal(42L, received.UserProperties["count"]);
            Assert.Equal(true, received.UserProperties["flag"]);
            Assert.Equal(new byte[] { 4, 5 }, received.UserProperties["bytes"]);
        }
    }

    [Fact]
    public void Crash_recovery_preserves_only_committed_effects()
    {
        string lockToken;
        using (var q = NewQueue())
        {
            q.Enqueue(MessageHelpers.New("a")); // completed
            q.Enqueue(MessageHelpers.New("b")); // left locked
            q.Enqueue(MessageHelpers.New("c")); // left active

            var first = q.Receive(ReceiveMode.PeekLock)!;
            q.Complete(first.LockToken!);
            lockToken = q.Receive(ReceiveMode.PeekLock)!.LockToken!;
        }

        using (var q = NewQueue())
        {
            Assert.Equal(1, q.Count); // only "c" active; "b" locked, "a" gone
            Assert.Equal(SettlementResult.Success, q.Complete(lockToken)); // "b" still locked and completable
            Assert.Equal(1, q.Count); // "c" remains active
            Assert.Equal("c", q.Receive(ReceiveMode.ReceiveAndDelete)!.MessageId);
            Assert.Equal(0, q.Count);
        }
    }

    [Fact]
    public void Purge_removes_stored_messages()
    {
        using (var q = NewQueue())
        {
            q.Enqueue(MessageHelpers.New());
            q.Enqueue(MessageHelpers.New());
            Assert.Equal(2, q.Count);
            q.Purge();
            Assert.Equal(0, q.Count);
        }

        using (var q = NewQueue())
        {
            Assert.Equal(0, q.Count);
        }
    }

    [Fact]
    public void Durable_queue_rejects_blank_database_path()
    {
        Assert.Throws<ArgumentException>(() => new MessageQueue("q", "  "));
    }
}
