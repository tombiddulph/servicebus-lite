using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class EmbeddedHostTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ParallelHostsHaveIndependentQueuesAndClocks()
    {
        var start = DateTimeOffset.UtcNow;
        var hosts = await Task.WhenAll(Enumerable.Range(0, 2).Select(_ =>
            ServiceBusLiteHost.StartAsync(o => o.InitialTime = start)));
        await using var first = hosts[0];
        await using var second = hosts[1];
        await Task.WhenAll(hosts.Select(h => h.Administration.CreateQueueAsync("orders")));
        await using var client = first.CreateClient();
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("private"));
        first.AdvanceTime(TimeSpan.FromHours(1));
        Assert.Equal(start, second.UtcNow);
        Assert.Throws<ArgumentOutOfRangeException>(() => first.AdvanceTime(TimeSpan.FromTicks(-1)));
        await using var other = second.CreateClient();
        await using var receiver = other.CreateReceiver("orders");
        Assert.Null(await receiver.PeekMessageAsync());
        await second.DisposeAsync();
        Assert.Throws<ObjectDisposedException>(() => second.CreateClient());
        await using var own = client.CreateReceiver("orders");
        Assert.Equal("private", (await own.PeekMessageAsync()).Body.ToString());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ManualTimeDrivesSchedulesLocksExpiryAndDuplicates(bool durable)
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            await using var host = await ServiceBusLiteHost.StartAsync(o =>
            {
                o.InitialTime = DateTimeOffset.UtcNow;
                if (durable)
                {
                    o.DatabasePath = Path.Combine(directory.FullName, "broker.db");
                }
            });
            await host.Administration.CreateQueueAsync(new CreateQueueOptions("orders")
            {
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5),
                LockDuration = TimeSpan.FromMinutes(1),
                DeadLetteringOnMessageExpiration = true
            });
            await using var client = host.CreateClient();
            await using var sender = client.CreateSender("orders");
            await using var receiver = client.CreateReceiver("orders");
            await sender.ScheduleMessageAsync(new ServiceBusMessage("later"), host.UtcNow.AddHours(2));
            var scheduled = await receiver.PeekMessageAsync();
            Assert.NotNull(scheduled);
            Assert.Equal(ServiceBusMessageState.Scheduled, scheduled.State);
            host.AdvanceTime(TimeSpan.FromHours(2));
            var locked = await receiver.ReceiveMessageAsync(Wait);
            Assert.Equal("later", locked.Body.ToString());
            host.AdvanceTime(TimeSpan.FromSeconds(61));
            var retry = await receiver.ReceiveMessageAsync(Wait);
            Assert.Equal(locked.SequenceNumber, retry.SequenceNumber);
            Assert.Equal(2, retry.DeliveryCount);
            await receiver.CompleteMessageAsync(retry);

            ServiceBusMessage ShortLived() => new("expires")
            {
                MessageId = "same", TimeToLive = TimeSpan.FromSeconds(30)
            };
            await sender.SendMessageAsync(ShortLived());
            host.AdvanceTime(TimeSpan.FromMinutes(1));
            await using var dead = client.CreateReceiver("orders", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            Assert.Equal("same", (await dead.PeekMessageAsync()).MessageId);
            await sender.SendMessageAsync(ShortLived());
            Assert.Null(await receiver.PeekMessageAsync());
            host.AdvanceTime(TimeSpan.FromMinutes(5));
            await sender.SendMessageAsync(ShortLived());
            Assert.Equal("same", (await receiver.PeekMessageAsync()).MessageId);
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Fact]
    public async Task ConfiguredTopicPublishesWhenTimeAdvances()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o =>
        {
            o.ConfigurationPath = Path.Combine(AppContext.BaseDirectory, "Config.json");
            o.InitialTime = DateTimeOffset.UtcNow;
        });
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("events");
        await using var receiver = client.CreateReceiver("events", "all");
        await sender.ScheduleMessageAsync(new ServiceBusMessage("event"), host.UtcNow.AddDays(1));
        Assert.Null(await receiver.PeekMessageAsync());
        host.AdvanceTime(TimeSpan.FromDays(1));
        var delivery = await receiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(delivery);
        Assert.Equal("event", delivery.Body.ToString());
        await receiver.CompleteMessageAsync(delivery);
    }

    [Fact]
    public async Task SqliteSurvivesHostDisposal()
    {
        var directory = Directory.CreateTempSubdirectory();
        void Configure(ServiceBusLiteOptions o) => o.DatabasePath = Path.Combine(directory.FullName, "broker.db");
        try
        {
            await using (var host = await ServiceBusLiteHost.StartAsync(Configure))
            {
                Assert.Throws<InvalidOperationException>(() => host.AdvanceTime(Wait));
                var collision = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    ServiceBusLiteHost.StartAsync(Configure));
                Assert.Contains("exclusive storage access", collision.Message, StringComparison.Ordinal);
                Assert.Contains("DatabasePath", collision.Message, StringComparison.Ordinal);
                await using var other = await ServiceBusLiteHost.StartAsync(o =>
                    o.DatabasePath = Path.Combine(directory.FullName, "independent.db"));
                await other.Administration.CreateQueueAsync("orders");
                await host.Administration.CreateQueueAsync("orders");
                await using var client = host.CreateClient();
                await using var sender = client.CreateSender("orders");
                await sender.SendMessageAsync(new ServiceBusMessage("persisted"));
            }
            Assert.True(File.Exists(Path.Combine(directory.FullName, "broker.db.lock")));
            await using var restarted = await ServiceBusLiteHost.StartAsync(Configure);
            await using var reader = restarted.CreateClient();
            await using var receiver = reader.CreateReceiver("orders");
            Assert.Equal("persisted", (await receiver.ReceiveMessageAsync(Wait)).Body.ToString());
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Fact]
    public async Task FailedAndCancelledStartupReleaseTheSqliteWriterLease()
    {
        var directory = Directory.CreateTempSubdirectory();
        var path = Path.Combine(directory.FullName, "broker.db");
        try
        {
            await Assert.ThrowsAsync<FileNotFoundException>(() =>
                ServiceBusLiteHost.StartAsync(o =>
                {
                    o.DatabasePath = path;
                    o.ConfigurationPath = Path.Combine(directory.FullName, "missing.json");
                }));

            using var cancellation = new CancellationTokenSource();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                ServiceBusLiteHost.StartAsync(o =>
                {
                    o.DatabasePath = path;
                    cancellation.Cancel();
                }, cancellation.Token));

            await using var host = await ServiceBusLiteHost.StartAsync(o => o.DatabasePath = path);
            await host.Administration.CreateQueueAsync("orders");
        }
        finally
        {
            directory.Delete(true);
        }
    }
}
