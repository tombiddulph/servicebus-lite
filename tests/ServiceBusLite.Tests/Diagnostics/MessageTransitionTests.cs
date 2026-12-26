using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Diagnostics;
using Xunit;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;
using static ServiceBusLite.Broker.ReceiveMode;

namespace ServiceBusLite.Tests.Diagnostics;

public sealed class MessageTransitionTests : IDisposable
{
    private readonly FakeTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("sbl-history-");
    private string Database => Path.Combine(_directory.FullName, "queue.db");

    public void Dispose() => _directory.Delete(recursive: true);

    private MessageQueue Open(bool durable, QueueOptions? options = null)
    {
        var history = new DiagnosticHistory(timeProvider: _clock);
        return durable
            ? new MessageQueue("orders", Database, options, _clock) { History = history }
            : new MessageQueue("orders", options, _clock) { History = history };
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AttemptsFollowOneInstanceThroughRetryExpiryAndDeferredRetrieval(bool durable)
    {
        using var queue = Open(durable);
        var message = MessageHelpers.New("same");
        var sequence = queue.Enqueue(message);
        var first = queue.Receive(PeekLock)!;
        _clock.Advance(TimeSpan.FromSeconds(5));
        Assert.NotNull(queue.RenewLock(first.LockToken!));
        Assert.Equal(SettlementResult.Success, queue.Abandon(first.LockToken!));
        var second = queue.Receive(PeekLock)!;
        _clock.Advance(queue.Options.LockDuration);
        Assert.Equal(SettlementResult.LockLost, queue.Complete(second.LockToken!));
        var third = queue.Receive(PeekLock)!;
        Assert.Equal(SettlementResult.Success, queue.Defer(third.LockToken!));
        Assert.Empty(queue.RetrieveDeferred([sequence, sequence + 1], PeekLock));
        var fourth = queue.RetrieveDeferred(sequence, PeekLock)!;
        Assert.Equal(SettlementResult.Success, queue.Complete(fourth.LockToken!));
        queue.Enqueue(message);

        var events = queue.History!.ReadAfter().Events;
        Assert.Equal([Published, Delivered, LockRenewed, Abandoned, Delivered, LockExpired,
            Delivered, Deferred, DeferredRetrieved, Completed, Published], events.Select(e => e.Kind));
        Assert.Equal([null, 1, 1, 1, 2, 2, 3, 3, 4, 4, null], events.Select(e => e.DeliveryAttempt));
        Assert.Equal(_clock.Start, events[0].TimestampUtc);
        Assert.Equal(_clock.GetUtcNow(), events[5].TimestampUtc);
        Assert.All(events.SkipLast(1), e =>
        {
            Assert.Same(events[0].Message, e.Message);
            Assert.Equal(sequence, e.SequenceNumber);
            Assert.Equal("same", e.Message.MessageId);
            Assert.Null(e.CapturedBodyBytes);
        });
        Assert.NotEqual(events[0].Message.InstanceId, events[^1].Message.InstanceId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SchedulingExpiryAndDeadLetterRemovalPreserveLineage(bool durable)
    {
        using var queue = Open(durable, new QueueOptions { DeadLetterOnExpiration = true });
        var due = _clock.Start.AddSeconds(5);
        Assert.True(queue.CancelScheduled(queue.Schedule(MessageHelpers.New(), due)));
        queue.Schedule(MessageHelpers.New(ttl: TimeSpan.FromSeconds(1)), due);
        _clock.Advance(TimeSpan.FromSeconds(5));
        queue.Receive(PeekLock);
        _clock.Advance(queue.Options.LockDuration);
        var dead = queue.DeadLetterQueue.Receive(ReceiveAndDelete)!;
        queue.Enqueue(MessageHelpers.New());
        queue.DeadLetter(queue.Receive(PeekLock)!.LockToken!, "private reason");
        queue.Purge();

        var events = queue.History!.ReadAfter().Events;
        Assert.Equal([Scheduled, Cancelled, Scheduled, Activated, Delivered, LockExpired, Expired,
            DeadLettered, ReceivedAndDeleted, Published, Delivered, DeadLettered, Removed], events.Select(e => e.Kind));
        Assert.All(events.Skip(2).Take(7), e => Assert.Same(events[2].Message, e.Message));
        Assert.Equal(queue.DeadLetterQueue.Name, events[7].EntityPath);
        Assert.Equal(dead.SequenceNumber, events[7].SequenceNumber);
        Assert.Equal(2, events[8].DeliveryAttempt);
        Assert.Same(events[9].Message, events[^1].Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ConfirmedRemovalOnlyReportsCommittedRows(bool durable)
    {
        using var queue = Open(durable);
        var skipped = queue.Enqueue(MessageHelpers.New());
        var removed = queue.Enqueue(MessageHelpers.New());
        var preview = queue.PreviewRemoval([skipped, removed, long.MaxValue]);
        queue.Receive(PeekLock);
        Assert.Equal([removed], queue.RemoveAvailable(preview).Removed);
        Assert.Empty(queue.RemoveAvailable(preview).Removed);
        var events = queue.History!.ReadAfter().Events;
        Assert.Equal([Published, Published, Delivered, Removed], events.Select(e => e.Kind));
        Assert.Same(events[1].Message, events[^1].Message);
        Assert.Equal(removed, events[^1].SequenceNumber);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DisabledCaptureLeavesAGapAndDoesNotChangeSettlement(bool durable)
    {
        using var queue = Open(durable, new QueueOptions { MaxDeliveryCount = 1 });
        var history = queue.History!;
        history.Enabled = false;
        queue.Enqueue(MessageHelpers.New());
        var locked = queue.Receive(PeekLock)!;
        history.Enabled = true;
        Assert.Equal(SettlementResult.Success, queue.Abandon(locked.LockToken!));
        Assert.Equal(1, queue.DeadLetterQueue.Count);
        var page = history.ReadAfter();
        Assert.Equal(new DiagnosticGap(1, 2), page.Gap);
        Assert.Equal([Abandoned, DeadLettered], page.Events.Select(e => e.Kind));
        Assert.Same(page.Events[0].Message, page.Events[1].Message);
    }

    [Fact]
    public void RollbackLeavesNoEventsAndRecoveryStartsANewHistory()
    {
        DiagnosticPage before;
        using (var queue = Open(true))
        {
            queue.Enqueue(MessageHelpers.New("same"));
            using var connection = new SqliteConnection($"Data Source={Database};Pooling=False");
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = """
                CREATE TRIGGER fail BEFORE INSERT ON queue_messages BEGIN SELECT RAISE(ABORT, 'failure'); END;
                """;
            command.ExecuteNonQuery();
            Assert.Throws<SqliteException>(() => queue.Enqueue(MessageHelpers.New("same")));
            var locked = queue.Receive(PeekLock)!;
            Assert.Throws<SqliteException>(() => queue.DeadLetter(locked.LockToken!, "rejected"));
            Assert.Empty(queue.DeadLetterQueue.Peek());
            Assert.Equal(SettlementResult.Success, queue.Abandon(locked.LockToken!));
            before = queue.History!.ReadAfter();
            Assert.Equal([Published, Delivered, Abandoned], before.Events.Select(e => e.Kind));
        }

        using var reopened = Open(true);
        Assert.NotNull(reopened.Receive(ReceiveAndDelete));
        var page = reopened.History!.ReadAfter(before.Next);
        Assert.True(page.BrokerChanged);
        var recovered = Assert.Single(page.Events);
        Assert.Equal(ReceivedAndDeleted, recovered.Kind);
        Assert.NotEqual(before.Events[0].Message.InstanceId, recovered.Message.InstanceId);
        Assert.Equal(2, recovered.DeliveryAttempt);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RedriveFromDeadLetterRecordsRedrivenAndCreatesDistinctChildInstance(bool durable)
    {
        using var queue = Open(durable, new QueueOptions
        {
            MaxDeliveryCount = 2,
            LockDuration = TimeSpan.FromSeconds(30)
        });
        queue.Enqueue(MessageHelpers.New("label-job-1"));

        var attempt1 = queue.Receive(PeekLock)!;
        _clock.Advance(TimeSpan.FromSeconds(5));
        Assert.Equal(SettlementResult.Success, queue.Abandon(attempt1.LockToken!));

        var attempt2 = queue.Receive(PeekLock)!;
        Assert.NotNull(attempt2);
        _clock.Advance(TimeSpan.FromSeconds(31));
        Assert.Equal(1, queue.DeadLetterQueue.Count);

        var deadSnapshot = Assert.Single(queue.DeadLetterQueue.Inspect(maxMessages: 1).Messages);
        var (status, sequences) = queue.DeadLetterQueue.Redrive(
            deadSnapshot.SequenceNumber,
            [(queue, MessageHelpers.New("label-job-1"), null)]);
        Assert.Equal(RedriveStatus.Committed, status);
        var redrivenSequence = Assert.Single(sequences);

        var redrivenAttempt = queue.Receive(PeekLock)!;
        Assert.Equal(redrivenSequence, redrivenAttempt.SequenceNumber);
        Assert.Equal(SettlementResult.Success, queue.Complete(redrivenAttempt.LockToken!));

        var events = queue.History!.ReadAfter().Events;
        Assert.Equal(
            [Published, Delivered, Abandoned, Delivered, LockExpired, DeadLettered, Redriven, Published, Delivered, Completed],
            events.Select(e => e.Kind));
        Assert.Equal([null, 1, 1, 2, 2, 2, 2, null, 1, 1], events.Select(e => e.DeliveryAttempt));

        var originalInstance = events[0].Message;
        var redrivenInstance = events[7].Message;
        Assert.NotEqual(originalInstance.InstanceId, redrivenInstance.InstanceId);
        Assert.Equal(originalInstance.InstanceId, redrivenInstance.ParentInstanceId);
        Assert.Equal(originalInstance.RootInstanceId, redrivenInstance.RootInstanceId);
        Assert.Equal(queue.DeadLetterQueue.Name, events[7].SourceEntityPath);
        Assert.All(events.Take(7), e => Assert.Equal(originalInstance.InstanceId, e.Message.InstanceId));
        Assert.All(events.Skip(7), e => Assert.Equal(redrivenInstance.InstanceId, e.Message.InstanceId));
    }
}
