using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Clock;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ClockDeadlineTests
{
    [Fact]
    public void Simultaneous_deadlines_are_observed_and_processed_and_stale_target_is_rejected()
    {
        var start = new DateTimeOffset(2026, 12, 26, 8, 0, 0, TimeSpan.Zero);
        var clock = new ManualBrokerClock(start);
        using var store = new QueueMetadataStore { Clock = clock };
        store.TryAdd(new QueueMetadata("orders", AmqpHost.DefaultQueueXml));
        using var host = new AmqpHost(5672, store, timeProvider: clock);
        Assert.True(host.Registry.TryGet("orders", out var binding));
        var queue = binding.Queue;
        var deadline = start.AddMinutes(1);
        queue.Enqueue(new Message());
        Assert.NotNull(queue.Receive(ReceiveMode.PeekLock));
        queue.Schedule(new Message(), deadline);
        queue.Enqueue(new Message { TimeToLive = TimeSpan.FromMinutes(1) });

        var manager = Assert.IsAssignableFrom<IBrokerClockManager>(host.ClockManager);
        var before = manager.GetClock();
        Assert.Equal(deadline, before.NextLock);
        Assert.Equal(deadline, before.NextScheduledActivation);
        Assert.Equal(deadline, before.NextExpiry);
        var after = manager.AdvanceToDeadline(deadline);
        Assert.Equal(deadline, after.UtcNow);
        Assert.Null(after.NextLock);
        Assert.Null(after.NextScheduledActivation);
        Assert.Null(after.NextExpiry);
        Assert.NotNull(queue.Receive(ReceiveMode.ReceiveAndDelete));
        Assert.NotNull(queue.Receive(ReceiveMode.ReceiveAndDelete));
        Assert.Null(queue.Receive(ReceiveMode.ReceiveAndDelete));
        var stale = Assert.Throws<ManagementException>(() => manager.AdvanceToDeadline(deadline));
        Assert.Equal(ManagementError.StaleTarget, stale.Error);
        Assert.Equal(deadline, manager.GetClock().UtcNow);
    }

    [Fact]
    public void Out_of_range_deadline_is_rejected_without_advancing()
    {
        var start = new DateTimeOffset(2026, 12, 26, 8, 0, 0, TimeSpan.Zero);
        var clock = new ManualBrokerClock(start);
        var target = start.AddDays(366);
        var manager = new NativeBrokerClockManager(
            clock,
            () => throw new Xunit.Sdk.XunitException("must not advance"),
            () => new BrokerClockStatus(BrokerClockMode.Manual, clock.GetUtcNow(), NextLock: target)
        );
        Assert.Equal(
            ManagementError.InvalidRequest,
            Assert.Throws<ManagementException>(() => manager.AdvanceToDeadline(target)).Error
        );
        Assert.Equal(start, clock.GetUtcNow());
    }
}
