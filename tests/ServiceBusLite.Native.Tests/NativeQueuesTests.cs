using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class NativeQueuesTests
{
    private static QueueMetadata Queue(string status = "Active") => new("Orders",
        $"""<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><Status>{status}</Status></QueueDescription>""");

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Administration_reschedules_under_metadata_then_topology_locks(bool enabled)
    {
        // Keep disposal inside the bounded task: even a lock regression must not block test teardown.
        await Task.Run(async () =>
            {
                using var store = new QueueMetadataStore();
                var clock = new SchedulingClock(store);
                using var queues = new NativeQueues(store, clock);
                var idle = enabled ? "<AutoDeleteOnIdle>PT5M</AutoDeleteOnIdle>" : "";
                Assert.True(store.TryAdd(new("read",
                    $"""<QueueDescription xmlns="{QueueMetadataStore.ServiceBusNamespace}">{idle}</QueueDescription>""")));
                Assert.True(queues.Registry.TryGet("read", out var binding));
                Assert.Equal(enabled ? TimeSpan.FromMinutes(5) : TimeSpan.MaxValue, binding.RootQueue.Options.AutoDeleteOnIdle);
                Assert.True(store.TryAdd(Queue()));
                var subscription = new SubscriptionConfiguration("short",
                    new SubscriptionProperties(null, null, null, null, null, null, null,
                        AutoDeleteOnIdle: TimeSpan.FromMinutes(6)), []);
                var topic = new TopicConfiguration("events", new TopicProperties(null, null, null), [subscription]);
                Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(
                    TopicMetadataOptionsMapper.FromConfiguration(topic) with { IsConfigurationOwned = false }));
                queues.StartAutoDelete();

                // Probe the instant the scheduler reads 'now', before GetTopics can re-enter metadata.
                clock.Probe = true;
                store.TouchQueue("read");
                Assert.True(clock.Observed);
                Assert.Equal(TimeSpan.FromMinutes(enabled ? 5 : 6), clock.Delay);
                clock.Probe = false;

                await Task.WhenAll(
                    Task.Run(() =>
                    {
                        for (int i = 0; i < 50; i++)
                        {
                            store.TouchQueue("read");
                        }
                    }),
                    Task.Run(() =>
                    {
                        for (int i = 0; i < 50; i++)
                        {
                            Assert.True(store.TryUpdate(Queue()));
                        }
                    }),
                    Task.Run(queues.RunAutoDeleteSweep)
                );
            })
            .WaitAsync(TimeSpan.FromSeconds(15));
    }

    private sealed class SchedulingClock(QueueMetadataStore store) : TimeProvider
    {
        public bool Probe { get; set; }
        public bool Observed { get; private set; }
        public TimeSpan? Delay { get; private set; }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            new RecordingTimer(this, store);

        private sealed class RecordingTimer(SchedulingClock clock, QueueMetadataStore metadata) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                if (clock.Probe)
                {
                    Assert.False(metadata.IsMetadataLockHeld);
                    Assert.False(metadata.QueueSync.IsHeldByCurrentThread);
                    clock.Delay = dueTime;
                }
                return true;
            }

            public void Dispose() { }
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }

        public override DateTimeOffset GetUtcNow()
        {
            if (Probe && store.QueueSync.IsHeldByCurrentThread)
            {
                Assert.True(store.IsMetadataLockHeld);
                Observed = true;
            }
            return new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        }
    }

    [Fact]
    public void Incremental_forwarding_checks_reachable_cycles_and_preserves_committed_links()
    {
        using var store = new QueueMetadataStore();
        static QueueMetadata Forward(string name, string target, string property = "ForwardTo") =>
            new(name, $"<QueueDescription><{property}>{target}</{property}></QueueDescription>");

        // Stage a reference before its target, as during configuration provisioning.
        Assert.True(store.AddQueueForConfiguration(Forward("first", "SECOND")));
        const string deadLetter = "ForwardDeadLetteredMessagesTo";
        var cycle = Assert.Throws<ArgumentException>(() => store.TryAdd(Forward("second", "First", deadLetter)));
        Assert.Contains("second -> first -> second", cycle.Message, StringComparison.Ordinal);
        Assert.Null(store.Get("second"));
        Assert.True(store.TryAdd(new("second", "<QueueDescription/>")));

        var missing = Assert.Throws<ArgumentException>(() => store.TryAdd(Forward("third", "missing", deadLetter)));
        Assert.Contains("'missing'", missing.Message, StringComparison.Ordinal);
        Assert.Contains("'third' ForwardDeadLetteredMessagesTo", missing.Message, StringComparison.Ordinal);
        Assert.True(store.TryAdd(Forward("third", "FIRST", deadLetter)));
        var referenced = Assert.Throws<InvalidOperationException>(() => store.TryRemove("first"));
        Assert.Contains("'third' (ForwardDeadLetteredMessagesTo)", referenced.Message, StringComparison.Ordinal);
        Assert.True(store.TryRemove("third"));
        Assert.True(store.TryRemove("first"));
        Assert.True(store.TryAdd(Forward("first", "second")));
        Assert.False(store.TryAdd(Forward("FIRST", "missing")));
        Assert.Throws<InvalidOperationException>(() => store.TryRemove("second"));
    }

    [Fact]
    public void Metadata_updates_preserve_generation_and_delete_recreate_invalidates_old_handles()
    {
        using var metadata = new QueueMetadataStore();
        using var queues = new NativeQueues(metadata, TimeProvider.System);
        Assert.True(metadata.TryAdd(Queue()));
        Assert.True(queues.Registry.TryGet("orders", out var original));
        Assert.True(metadata.TryUpdate(Queue("SendDisabled")));
        Assert.True(queues.Registry.IsCurrent(original));
        Assert.False(original.CanSend);
        Assert.True(original.CanReceive);
        Assert.True(metadata.TryRemove("ORDERS"));
        Assert.True(metadata.TryAdd(Queue()));
        Assert.False(queues.Registry.IsCurrent(original));
        Assert.True(queues.Registry.TryGet("orders", out var current));
        Assert.True(current.CanSend);
        Assert.NotEqual(original.Generation, current.Generation);
        Assert.Throws<ObjectDisposedException>(() => original.Queue.Enqueue(new Message()));
    }

    [Fact]
    public void Reopen_keeps_wire_bytes_and_committed_delete_removes_old_generation()
    {
        var sandbox = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Combine(sandbox.FullName, "store.db");
            byte[] wire = [0x00, 0x53, 0x75, 0xa0, 1, 42];
            using (var metadata = new QueueMetadataStore(path))
            {
                Assert.True(metadata.TryAdd(Queue()));
                using var queues = new NativeQueues(metadata, TimeProvider.System);
                Assert.True(queues.Registry.TryGet("orders", out var binding));
                binding.Queue.Enqueue(new Message { Payload = wire });
            }
            using (var metadata = new QueueMetadataStore(path))
            using (var queues = new NativeQueues(metadata, TimeProvider.System))
            {
                Assert.True(queues.Registry.TryGet("orders", out var binding));
                Assert.Equal(wire, Assert.Single(binding.Queue.Peek(1)).Payload);
                Assert.True(metadata.TryRemove("orders"));
                Assert.True(metadata.TryAdd(Queue()));
                Assert.True(queues.Registry.TryGet("orders", out var empty));
                Assert.Empty(empty.Queue.Peek(1));
            }
        }
        finally { sandbox.Delete(recursive: true); }
    }
}
