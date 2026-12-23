using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class QueueSignalTests
{
    [Fact]
    public async Task WaitForChange_WakesOnEnqueueAndLeavesNoWaiter()
    {
        using var queue = new MessageQueue("orders");
        var version = queue.ChangeVersion;
        var waiting = queue.WaitForChangeAsync(version, TimeSpan.FromSeconds(5));

        Assert.False(waiting.IsCompleted);
        Assert.Equal(1, queue.WaiterCount);
        queue.Enqueue(MessageHelpers.New());
        await waiting.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, queue.WaiterCount);
        Assert.NotNull(queue.Receive(ReceiveMode.ReceiveAndDelete));
    }

    [Fact]
    public async Task WaitForChange_TimeoutCancellationAndDisposalRemoveTheWaiter()
    {
        var timed = new MessageQueue("timed");
        await timed.WaitForChangeAsync(timed.ChangeVersion, TimeSpan.FromMilliseconds(20));
        Assert.Equal(0, timed.WaiterCount);
        timed.Dispose();

        using var queue = new MessageQueue("orders");
        using var cancel = new CancellationTokenSource();
        var canceled = queue.WaitForChangeAsync(queue.ChangeVersion, TimeSpan.FromSeconds(30), cancel.Token);
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled);
        Assert.Equal(0, queue.WaiterCount);

        var disposed = queue.WaitForChangeAsync(queue.ChangeVersion, TimeSpan.FromSeconds(30));
        queue.Dispose();
        await disposed.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, queue.WaiterCount);
    }

    [Fact]
    public async Task WaitForChange_WakesOnAbandonAndLockExpiry()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", new QueueOptions { LockDuration = TimeSpan.FromSeconds(5) }, clock);
        queue.Enqueue(MessageHelpers.New());
        var first = queue.Receive(ReceiveMode.PeekLock)!;

        var abandonWait = queue.WaitForChangeAsync(queue.ChangeVersion, TimeSpan.FromSeconds(5));
        Assert.Equal(SettlementResult.Success, queue.Abandon(first.LockToken!));
        await abandonWait.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, queue.WaiterCount);

        var second = queue.Receive(ReceiveMode.PeekLock)!;
        var expiryWait = queue.WaitForChangeAsync(queue.ChangeVersion, TimeSpan.FromSeconds(5));
        clock.Advance(TimeSpan.FromSeconds(5));
        queue.ProcessTimeChange();
        await expiryWait.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, queue.WaiterCount);
        var redelivered = queue.Receive(ReceiveMode.PeekLock);
        Assert.NotNull(redelivered);
        Assert.Equal(3, redelivered!.DeliveryCount);
        Assert.Equal(second.SequenceNumber, redelivered.SequenceNumber);
    }

    [Fact]
    public async Task WaitForChange_WakesOnScheduledActivationAndHonoursTheDueDeadline()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", timeProvider: clock);
        queue.Schedule(MessageHelpers.New("later"), clock.GetUtcNow() + TimeSpan.FromMinutes(2));
        var dueWait = queue.WaitForChangeAsync(queue.ChangeVersion, TimeSpan.FromSeconds(5));
        clock.Advance(TimeSpan.FromMinutes(2));
        queue.ProcessTimeChange();
        await dueWait.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal("later", queue.Receive(ReceiveMode.ReceiveAndDelete)!.MessageId);

        using var realtime = new MessageQueue("realtime");
        realtime.Schedule(MessageHelpers.New(), DateTimeOffset.UtcNow.AddMilliseconds(40));
        var wait = realtime.WaitForChangeAsync(realtime.ChangeVersion, TimeSpan.FromSeconds(5));
        await wait.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, realtime.WaiterCount);
        Assert.NotNull(realtime.Receive(ReceiveMode.ReceiveAndDelete));
    }

    [Fact]
    public async Task WaitForChange_WakesWhenASessionBecomesAvailable()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("sessions",
            new QueueOptions { RequiresSession = true, LockDuration = TimeSpan.FromSeconds(5) }, clock);
        queue.Enqueue(SessionMessage("first"));
        Assert.NotNull(queue.TryAcquireSession("s1", "owner"));
        Assert.Null(queue.AcquireNextSession("waiting"));

        var releaseWait = queue.WaitForChangeAsync(queue.ChangeVersion, TimeSpan.FromSeconds(5));
        Assert.True(queue.ReleaseSessionLock("s1", "owner"));
        await releaseWait.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal("s1", queue.AcquireNextSession("waiting")!.SessionId);
        Assert.True(queue.ReleaseSessionLock("s1", "waiting"));

        queue.Enqueue(SessionMessage("second"));
        Assert.NotNull(queue.TryAcquireSession("s1", "owner"));
        var expiryWait = queue.WaitForChangeAsync(queue.ChangeVersion, TimeSpan.FromSeconds(5));
        clock.Advance(TimeSpan.FromSeconds(5));
        queue.ProcessTimeChange();
        await expiryWait.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, queue.WaiterCount);
        Assert.NotNull(queue.AcquireNextSession("after-expiry"));
    }

    [Fact]
    public async Task WaitForChange_OnDeadLetterQueueHonoursParentDeadlines()
    {
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            DefaultTimeToLive = TimeSpan.FromMilliseconds(100),
            DeadLetterOnExpiration = true
        });
        var deadLetters = queue.DeadLetterQueue;
        var wakeOnEnqueue = deadLetters.WaitForChangeAsync(deadLetters.ChangeVersion, TimeSpan.FromSeconds(5));
        queue.Enqueue(MessageHelpers.New("expires"));
        await wakeOnEnqueue.WaitAsync(TimeSpan.FromSeconds(2));

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        await deadLetters.WaitForChangeAsync(deadLetters.ChangeVersion, TimeSpan.FromSeconds(5))
            .WaitAsync(TimeSpan.FromSeconds(2));
        stopwatch.Stop();
        Assert.True(stopwatch.Elapsed >= TimeSpan.FromMilliseconds(50),
            $"Dead-letter waiter returned before the parent deadline: {stopwatch.Elapsed.TotalMilliseconds:F1} ms.");
        var expired = deadLetters.Receive(ReceiveMode.ReceiveAndDelete);
        for (var attempt = 0; expired is null && attempt < 20; attempt++)
        {
            await Task.Delay(5);
            expired = deadLetters.Receive(ReceiveMode.ReceiveAndDelete);
        }
        Assert.NotNull(expired);
        Assert.Equal("MessageTimeToLiveExpired", expired!.DeadLetterReason);
    }

    [Fact]
    public async Task Earlier_parent_deadline_wakes_an_existing_dead_letter_waiter()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            DefaultTimeToLive = TimeSpan.FromMinutes(5),
            DeadLetterOnExpiration = true
        }, clock);
        var deadLetters = queue.DeadLetterQueue;
        queue.Enqueue(MessageHelpers.New("later"));
        var wait = deadLetters.WaitForChangeAsync(deadLetters.ChangeVersion, TimeSpan.FromMinutes(30));
        Assert.False(wait.IsCompleted);

        queue.Enqueue(new Message
        {
            Payload = "x"u8.ToArray(),
            TimeToLive = TimeSpan.FromMinutes(1)
        });
        await wait.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, deadLetters.WaiterCount);
    }

    private static Message SessionMessage(string id) => new()
    {
        Payload = "x"u8.ToArray(),
        MessageId = id,
        SessionId = "s1"
    };
}
