using System.Collections;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Net;
using System.Net.Sockets;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class TopicSchedulerConcurrencyTests
{
    [Fact]
    public async Task Concurrent_scheduler_scan_cannot_overwrite_an_earlier_timer_with_stale_results()
    {
        var time = new ControlledTimeProvider();
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
                {"Name":"events","Subscriptions":[{"Name":"all"}]}
            ]}]}}
            """), _ => { });
        using var host = new AmqpHost(FreePort(), store, timeProvider: time);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var reader = host.CreateManagementReader();
        var topic = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), ct)).Items).Id;
        var sender = (IMessageSender)reader;
        await sender.SendAsync(new SendRequest(topic, "later"u8.ToArray(),
            ScheduledFor: DateTimeOffset.UtcNow.AddMinutes(10)), ct);
        Assert.True(time.LastChangeDue is { } laterDelay && laterDelay > TimeSpan.FromMinutes(5));

        time.BlockNextUtcNow();
        var staleScan = Task.Run(() => RescheduleTopicScheduler(host), ct);
        Task? earlierSend = null;
        try
        {
            await time.Entered.WaitAsync(ct);

            earlierSend = Task.Run(() => sender.SendAsync(new SendRequest(topic, "earlier"u8.ToArray(),
                ScheduledFor: DateTimeOffset.UtcNow.AddMinutes(1)), CancellationToken.None));
            var deadline = DateTimeOffset.UtcNow.AddSeconds(5);
            while (NextScheduledDue(host) >= DateTimeOffset.UtcNow.AddMinutes(5))
            {
                Assert.True(DateTimeOffset.UtcNow < deadline,
                    "Earlier scheduled state was not published while the stale scan was paused.");
                await Task.Delay(10, ct);
            }

            // On the old unsynchronized scan the earlier send completes and arms the timer first.
            // With the scheduler lock held for scan+arm it remains blocked until the paused scan releases.
            await Task.WhenAny(earlierSend, Task.Delay(TimeSpan.FromSeconds(1), ct));
        }
        finally
        {
            time.Release();
        }
        await Task.WhenAll(staleScan, earlierSend!).WaitAsync(ct);

        var last = time.LastChangeDue;
        Assert.True(last is { } delay && delay > TimeSpan.Zero && delay < TimeSpan.FromMinutes(5),
            $"Final scheduler delay was {last}; a stale later scan overwrote the earlier deadline.");
    }

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "RescheduleTopicScheduler")]
    private static extern void RescheduleTopicScheduler(AmqpHost host);

    private static DateTimeOffset NextScheduledDue(AmqpHost host)
    {
        var topics = (IDictionary)typeof(AmqpHost)
            .GetField("_topics", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(host)!;
        var earliest = DateTimeOffset.MaxValue;
        foreach (DictionaryEntry entry in topics)
        {
            var scheduled = entry.Value!.GetType()
                .GetProperty("Scheduled", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)!
                .GetValue(entry.Value)!;
            var state = scheduled.GetType()
                .GetMethod("GetScheduledState", BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(scheduled, null)!;
            var hasScheduled = (bool)state.GetType().GetField("Item1")!.GetValue(state)!;
            var nextDue = (DateTimeOffset)state.GetType().GetField("Item2")!.GetValue(state)!;
            if (hasScheduled && nextDue < earliest)
            {
                earliest = nextDue;
            }
        }
        return earliest;
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class ControlledTimeProvider : TimeProvider
    {
        private readonly Lock _gate = new();
        private TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private bool _blockNext;
        private TimeSpan? _lastChangeDue;

        public Task Entered
        {
            get
            {
                lock (_gate)
                {
                    return _entered.Task;
                }
            }
        }

        public TimeSpan? LastChangeDue
        {
            get
            {
                lock (_gate)
                {
                    return _lastChangeDue;
                }
            }
        }

        public void BlockNextUtcNow()
        {
            lock (_gate)
            {
                _entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _blockNext = true;
            }
        }

        public void Release()
        {
            TaskCompletionSource release;
            lock (_gate)
            {
                release = _release;
            }
            release.TrySetResult();
        }

        public override DateTimeOffset GetUtcNow()
        {
            bool block;
            TaskCompletionSource entered;
            TaskCompletionSource release;
            lock (_gate)
            {
                block = _blockNext;
                _blockNext = false;
                entered = _entered;
                release = _release;
            }
            if (block)
            {
                entered.TrySetResult();
                release.Task.GetAwaiter().GetResult();
            }
            return DateTimeOffset.UtcNow;
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            new RecordingTimer(this, base.CreateTimer(callback, state, dueTime, period));

        private void RecordChange(TimeSpan dueTime)
        {
            lock (_gate)
            {
                _lastChangeDue = dueTime;
            }
        }

        private sealed class RecordingTimer(ControlledTimeProvider owner, ITimer inner) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                owner.RecordChange(dueTime);
                return inner.Change(dueTime, period);
            }

            public void Dispose() => inner.Dispose();

            public ValueTask DisposeAsync() => inner.DisposeAsync();
        }
    }
}
