using System.Text.Json;
using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class QueueSnapshotTests : IDisposable
{
    private readonly FakeTimeProvider _clock = new(DateTimeOffset.UtcNow);
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("servicebus-lite-");

    public void Dispose() => _directory.Delete(recursive: true);

    private MessageQueue NewQueue(bool durable, string name = "q")
    {
        var options = new QueueOptions { DeadLetterOnExpiration = true };
        return durable
            ? new MessageQueue(name, Path.Combine(_directory.FullName, "queues.db"), options, _clock)
            : new MessageQueue(name, options, _clock);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Inspection_preserves_deliveries_and_sdk_visibility(bool durable)
    {
        using var queue = NewQueue(durable);
        queue.Enqueue(MessageHelpers.New("failed"));
        queue.DeadLetter(queue.Receive(ReceiveMode.PeekLock)!.LockToken!, "Rejected", "bad data");
        queue.Enqueue(MessageHelpers.New("deferred"));
        queue.Defer(queue.Receive(ReceiveMode.PeekLock)!.LockToken!);
        queue.Enqueue(MessageHelpers.New("locked", TimeSpan.FromMinutes(2)));
        var delivery = queue.Receive(ReceiveMode.PeekLock)!;
        var due = _clock.Start.AddHours(1);
        queue.Schedule(MessageHelpers.New("scheduled"), due);
        queue.Enqueue(MessageHelpers.New("active"));

        var snapshot = queue.Inspect();
        Assert.False(snapshot.IsDeadLetterQueue);
        Assert.Equal(new QueueCounts(1, 1, 1, 1), snapshot.Counts);
        Assert.Equal(["deferred", "locked", "scheduled", "active"], snapshot.Messages.Select(m => m.MessageId));
        Assert.Equal(due, snapshot.Messages[2].ScheduledFor);
        var locked = Assert.Single(queue.Inspect(MessageState.Locked).Messages);
        Assert.Equal(delivery.LockedUntil, locked.LockedUntil);
        Assert.Equal(_clock.Start.AddMinutes(2), locked.ExpiresAt);
        Assert.Equal(1, locked.DeliveryCount);
        var json = JsonSerializer.Serialize(snapshot);
        Assert.DoesNotContain("LockToken", json);
        Assert.DoesNotContain(delivery.LockToken!, json);

        var deadLetters = queue.DeadLetterQueue.Inspect();
        Assert.True(deadLetters.IsDeadLetterQueue);
        Assert.Equal(1, deadLetters.Counts.Total);
        var failed = Assert.Single(deadLetters.Messages);
        Assert.Equal("Rejected", failed.DeadLetterReason);
        Assert.Equal("bad data", failed.DeadLetterDescription);
        Assert.Null(failed.ExpiresAt);

        snapshot.Messages[3].Payload![0] = 0;
        Assert.Equal(1, queue.Count);
        Assert.Equal("active", Assert.Single(queue.Peek()).MessageId);
        var first = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal("x"u8.ToArray(), first.Payload);
        Assert.Equal(1, first.DeliveryCount);
        Assert.Equal(SettlementResult.Success, queue.Complete(delivery.LockToken!));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Filtered_pages_resume_at_the_next_match_but_exact_lookup_never_advances(bool durable)
    {
        using var queue = NewQueue(durable);
        var first = queue.Enqueue(MessageHelpers.New());
        var gap = queue.Schedule(MessageHelpers.New(), _clock.Start.AddDays(1));
        Assert.True(queue.CancelScheduled(gap));
        var scheduled = queue.Schedule(MessageHelpers.New(), _clock.Start.AddDays(1));
        var last = queue.Enqueue(MessageHelpers.New());

        var page = queue.Inspect(MessageState.Active, maxMessages: 1);
        Assert.Equal(new QueueCounts(2, 0, 0, 1), page.Counts);
        Assert.Equal(first, Assert.Single(page.Messages).SequenceNumber);
        Assert.NotNull(page.NextSequenceNumber);
        Assert.Equal(last, page.NextSequenceNumber);
        var next = queue.Inspect(MessageState.Active, page.NextSequenceNumber.Value);
        Assert.Equal(last, Assert.Single(next.Messages).SequenceNumber);
        Assert.Null(next.NextSequenceNumber);
        Assert.Empty(queue.Inspect(fromSequenceNumber: gap, exact: true).Messages);
        Assert.Empty(queue.Inspect(MessageState.Active, scheduled, exact: true).Messages);
        Assert.Equal(scheduled, Assert.Single(queue.Inspect(fromSequenceNumber: scheduled, exact: true).Messages).SequenceNumber);
        var counts = queue.Inspect(maxMessages: 0);
        Assert.Empty(counts.Messages);
        Assert.Null(counts.NextSequenceNumber);
        Assert.Equal(page.Counts, counts.Counts);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Byte_limit_accounts_for_text_and_allows_progress_past_an_oversized_envelope(bool durable)
    {
        using var queue = NewQueue(durable);
        queue.Enqueue(MessageHelpers.New("a"));
        var second = queue.Enqueue(MessageHelpers.New("b"));
        var large = queue.Enqueue(new Message { Payload = new byte[1024 * 1024 + 1], MessageId = "large" });
        var last = queue.Enqueue(MessageHelpers.New("c"));

        var page = queue.Inspect(maxBytes: 5);
        Assert.Equal("a", Assert.Single(page.Messages).MessageId);
        Assert.Equal(second, page.NextSequenceNumber);
        Assert.Equal(large, queue.Inspect(fromSequenceNumber: second).NextSequenceNumber);
        var oversized = queue.Inspect(fromSequenceNumber: large);
        var row = Assert.Single(oversized.Messages);
        Assert.Equal("large", row.MessageId);
        Assert.Equal(1024 * 1024 + 1, row.PayloadSize);
        Assert.Null(row.Payload);
        Assert.Equal(last, oversized.NextSequenceNumber);
        Assert.Equal("c", Assert.Single(queue.Inspect(fromSequenceNumber: last).Messages).MessageId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Inspection_applies_due_work_without_counting_a_redelivery(bool durable)
    {
        using var queue = NewQueue(durable);
        var delay = queue.Options.LockDuration;
        queue.Enqueue(MessageHelpers.New("locked"));
        var delivery = queue.Receive(ReceiveMode.PeekLock)!;
        queue.Schedule(MessageHelpers.New("scheduled"), _clock.Start + delay);
        queue.Enqueue(MessageHelpers.New("expiring", delay));

        _clock.Advance(delay - TimeSpan.FromTicks(1));
        Assert.Equal(new QueueCounts(1, 1, 0, 1), queue.Inspect().Counts);
        _clock.Advance(TimeSpan.FromTicks(1));
        var due = queue.Inspect();
        Assert.Equal(new QueueCounts(2, 0, 0, 0), due.Counts);
        Assert.Equal([1, 0], due.Messages.Select(m => m.DeliveryCount));
        Assert.Null(due.Messages[0].LockedUntil);
        Assert.Equal(SettlementResult.LockLost, queue.Complete(delivery.LockToken!));
        Assert.Equal(2, queue.Receive(ReceiveMode.PeekLock)!.DeliveryCount);
        Assert.Equal("expiring", Assert.Single(queue.DeadLetterQueue.Inspect().Messages).MessageId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Inspection_races_settlement_expiry_and_activation_under_one_lock(bool durable)
    {
        using var queue = NewQueue(durable);
        queue.Enqueue(MessageHelpers.New("locked"));
        var delivery = queue.Receive(ReceiveMode.PeekLock)!;
        var delay = TimeSpan.FromSeconds(5);
        queue.Enqueue(MessageHelpers.New("expiring", delay));
        var scheduled = queue.Schedule(MessageHelpers.New("due"), _clock.Start + delay);

        _clock.Advance(delay);
        QueueSnapshot? snapshot = null;
        Parallel.Invoke(
            () => snapshot = queue.Inspect(),
            () => Assert.Equal(SettlementResult.Success, queue.Complete(delivery.LockToken!)),
            () => Assert.Equal(scheduled, Assert.Single(queue.Peek()).SequenceNumber),
            () => Assert.False(queue.CancelScheduled(scheduled)));

        Assert.NotNull(snapshot);
        Assert.Equal(snapshot.Counts.Total, snapshot.Messages.Count);
        Assert.Equal(scheduled, Assert.Single(snapshot.Messages, m => m.State == MessageState.Active).SequenceNumber);
        Assert.Equal(new QueueCounts(1, 0, 0, 0), queue.Inspect().Counts);
        var expired = Assert.Single(queue.DeadLetterQueue.Inspect().Messages);
        Assert.Equal("MessageTimeToLiveExpired", expired.DeadLetterReason);
        Assert.Equal("expiring", expired.MessageId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Topic_schedules_remain_pending_for_the_publisher_even_when_overdue(bool durable)
    {
        const string path = "events/$scheduled";
        using var queue = NewQueue(durable, path);
        var due = _clock.Start.AddMinutes(1);
        var sequence = queue.Schedule(MessageHelpers.New("publish", TimeSpan.FromSeconds(1)), due);
        Assert.Equal(due, Assert.Single(queue.Inspect().Messages).ScheduledFor);
        _clock.Advance(TimeSpan.FromMinutes(1));
        Assert.Equal(MessageState.Scheduled, Assert.Single(queue.Inspect().Messages).State);
        _clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(sequence, Assert.Single(queue.Inspect(MessageState.Scheduled).Messages).SequenceNumber);
        if (durable)
        {
            queue.Dispose();
            using var reopened = NewQueue(true, path);
            Assert.Equal(sequence, Assert.Single(reopened.Inspect(MessageState.Scheduled).Messages).SequenceNumber);
        }
    }

    [Fact]
    public void Invalid_filters_and_budget_overrides_are_rejected()
    {
        using var queue = NewQueue(false);
        Assert.Throws<ArgumentOutOfRangeException>(() => queue.Inspect((MessageState)99));
        Assert.Throws<ArgumentOutOfRangeException>(() => queue.Inspect(fromSequenceNumber: -1));
        Assert.Throws<ArgumentOutOfRangeException>(() => queue.Inspect(maxMessages: -1));
        Assert.Throws<ArgumentOutOfRangeException>(() => queue.Inspect(maxMessages: 101));
        Assert.Throws<ArgumentOutOfRangeException>(() => queue.Inspect(maxBytes: 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => queue.Inspect(maxBytes: 1024 * 1024 + 1));
    }
}
