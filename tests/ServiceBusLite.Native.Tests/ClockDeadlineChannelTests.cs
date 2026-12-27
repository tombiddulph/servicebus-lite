using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Native.Clock;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ClockDeadlineChannelTests
{
    [Fact]
    public async Task Deadline_advance_survives_channel_reconnection_and_refresh()
    {
        var start = new DateTimeOffset(2026, 12, 26, 8, 0, 0, TimeSpan.Zero);
        var clock = new ManualBrokerClock(start);
        using var store = new QueueMetadataStore { Clock = clock };
        store.TryAdd(new QueueMetadata("orders", AmqpHost.DefaultQueueXml));
        using var host = new AmqpHost(5672, store, timeProvider: clock);
        Assert.True(host.Registry.TryGet("orders", out var binding));
        var target = start.AddMinutes(1);
        binding.Queue.Enqueue(new Message());
        Assert.NotNull(binding.Queue.Receive(ReceiveMode.PeekLock));
        binding.Queue.Schedule(new Message(), target);
        var instance = $"cd-{Guid.NewGuid():N}"[..16];
        await using var server = await LocalManagementServer.StartAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = instance,
                Reader = host.CreateManagementReader(),
                ClockManager = host.ClockManager,
            }
        );
        var options = new LocalManagementClientOptions
        {
            Instance = instance,
            Capability = server.Capability,
        };
        await using (var client = await LocalManagementClient.ConnectAsync(options))
        {
            var initial = client.GetClock();
            Assert.Equal(target, initial.NextLock);
            Assert.Equal(target, initial.NextScheduledActivation);
            var advanced = client.AdvanceToDeadline(target);
            Assert.Equal(target, advanced.UtcNow);
            Assert.Null(advanced.NextLock);
            Assert.Null(advanced.NextScheduledActivation);
            var stale = Assert.Throws<ManagementException>(() => client.AdvanceToDeadline(target));
            Assert.Equal(ManagementError.StaleTarget, stale.Error);
        }

        await using var reconnected = await LocalManagementClient.ConnectAsync(options);
        var refreshed = reconnected.GetClock();
        Assert.Equal(target, refreshed.UtcNow);
        Assert.Null(refreshed.NextLock);
        Assert.Null(refreshed.NextScheduledActivation);
        Assert.Equal(target, (await reconnected.GetBrokerAsync(default)).BrokerUtcNow);
        Assert.NotNull(binding.Queue.Receive(ReceiveMode.ReceiveAndDelete));
        Assert.NotNull(binding.Queue.Receive(ReceiveMode.ReceiveAndDelete));
        Assert.Null(binding.Queue.Receive(ReceiveMode.ReceiveAndDelete));
    }
}
