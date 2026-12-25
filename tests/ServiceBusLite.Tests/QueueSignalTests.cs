using System.Threading.Channels;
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
        var clock = new ManualTimeProvider();
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            DefaultTimeToLive = TimeSpan.FromMilliseconds(100),
            DeadLetterOnExpiration = true
        }, clock);
        var deadLetters = queue.DeadLetterQueue;

        var wakeOnEnqueue = deadLetters.WaitForChangeAsync(deadLetters.ChangeVersion, TimeSpan.FromSeconds(5));
        Assert.Equal(1, deadLetters.WaiterCount);
        Assert.Equal(TimeSpan.FromSeconds(5), (await clock.NextTimerAsync()).DueTime);
        queue.Enqueue(MessageHelpers.New("expires"));
        await wakeOnEnqueue.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, deadLetters.WaiterCount);
        Assert.Null(deadLetters.Receive(ReceiveMode.ReceiveAndDelete));

        var deadlineWait = deadLetters.WaitForChangeAsync(deadLetters.ChangeVersion, TimeSpan.FromSeconds(5));
        Assert.Equal(1, deadLetters.WaiterCount);
        var deadlineTimer = await clock.NextTimerAsync();
        Assert.InRange(deadlineTimer.DueTime, TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(101));

        clock.Advance(TimeSpan.FromMilliseconds(100));
        deadlineTimer.Fire();
        await deadlineWait.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, deadLetters.WaiterCount);

        var expired = deadLetters.Receive(ReceiveMode.ReceiveAndDelete);
        Assert.NotNull(expired);
        Assert.Equal("expires", expired!.MessageId);
        Assert.Equal("MessageTimeToLiveExpired", expired.DeadLetterReason);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WaitForChange_RechecksDeadlineAfterEarlyTimer(bool deadLetter)
    {
        var clock = new ManualTimeProvider();
        var ttl = TimeSpan.FromMilliseconds(100);
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            DefaultTimeToLive = ttl,
            DeadLetterOnExpiration = true
        }, clock);
        var target = deadLetter ? queue.DeadLetterQueue : queue;
        if (deadLetter)
        {
            queue.Enqueue(MessageHelpers.New("expires"));
        }
        else
        {
            queue.Schedule(MessageHelpers.New("due"), clock.GetUtcNow() + ttl);
        }

        var wait = target.WaitForChangeAsync(target.ChangeVersion, TimeSpan.FromSeconds(5));
        Assert.Equal(1, target.WaiterCount);
        var first = await clock.NextTimerAsync();
        Assert.InRange(first.DueTime, ttl, ttl + TimeSpan.FromMilliseconds(1));

        var rearmed = clock.NextTimerAsync();
        clock.Advance(TimeSpan.FromMilliseconds(25));
        first.Fire();
        Assert.Same(rearmed, await Task.WhenAny(wait, rearmed));
        Assert.False(wait.IsCompleted);
        Assert.Equal(1, target.WaiterCount);

        var rearmedTimer = await rearmed;
        Assert.InRange(rearmedTimer.DueTime, TimeSpan.FromMilliseconds(75), TimeSpan.FromMilliseconds(76));

        clock.Advance(TimeSpan.FromMilliseconds(75));
        rearmedTimer.Fire();
        await wait.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, target.WaiterCount);

        var received = target.Receive(ReceiveMode.ReceiveAndDelete);
        Assert.NotNull(received);
        Assert.Equal(deadLetter ? "expires" : "due", received!.MessageId);
        if (deadLetter)
        {
            Assert.Equal("MessageTimeToLiveExpired", received.DeadLetterReason);
        }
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

    // Expose each one-shot timer so tests can fire it independently of UTC time.
    private sealed class ManualTimeProvider : TimeProvider
    {
        private readonly Channel<RequestedTimer> _timers = Channel.CreateUnbounded<RequestedTimer>();
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => Interlocked.Read(ref _ticks);
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddTicks(GetTimestamp());
        public void Advance(TimeSpan delta) => Interlocked.Add(ref _ticks, delta.Ticks);

        public Task<RequestedTimer> NextTimerAsync() =>
            _timers.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(2));

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new RequestedTimer(callback, state, dueTime);
            _timers.Writer.TryWrite(timer);
            return timer;
        }
    }

    private sealed class RequestedTimer(TimerCallback callback, object? state, TimeSpan dueTime) : ITimer
    {
        public TimeSpan DueTime => dueTime;
        public void Fire() => callback(state);
        public bool Change(TimeSpan dueTime, TimeSpan period) => throw new NotSupportedException();
        public void Dispose() { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
