using System.Net;
using System.Net.Sockets;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class TimeProviderConformanceTests
{
    [Fact]
    public async Task Management_observations_and_reviews_use_the_injected_time_provider()
    {
        var start = new DateTimeOffset(2030, 5, 6, 7, 8, 9, TimeSpan.Zero);
        var clock = new ControllableTimeProvider(start);
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[{"Name":"orders"}],
              "Topics":[{"Name":"events","Subscriptions":[{"Name":"all"}]}]}]}}
            """), _ => { });
        using var host = new AmqpHost(FreePort(), store, timeProvider: clock);
        host.Start();
        var reader = host.CreateManagementReader();

        Assert.Equal(start, (await reader.GetBrokerAsync(default)).StartedAt);
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var topic = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), default)).Items).Id;

        clock.Now = start.AddMinutes(30);
        Assert.Equal(clock.Now, (await reader.GetCountsAsync(queue, default)).ObservedAt);
        var preview = ((IRoutingPreview)reader).Preview(new SendRequest(topic, "route"u8.ToArray()), default);
        Assert.Equal(clock.Now, preview.ObservedAt);

        var sender = (IMessageSender)reader;
        var invalid = await Assert.ThrowsAsync<ManagementException>(() => sender.SendAsync(
            new SendRequest(queue, "now"u8.ToArray(), ScheduledFor: clock.Now), default));
        Assert.Equal(ManagementError.InvalidRequest, invalid.Error);
        var scheduled = await sender.SendAsync(
            new SendRequest(queue, "later"u8.ToArray(), ScheduledFor: clock.Now.AddSeconds(1)), default);
        Assert.NotNull(scheduled.SequenceNumber);
        var active = await sender.SendAsync(new SendRequest(queue, "remove"u8.ToArray()), default);
        var sequence = Assert.IsType<long>(active.SequenceNumber);

        var removal = ((IMessageRemoval)reader).CreateRemovalSession();
        var review = removal.Preview(new RemovalSelection(queue, Subqueue.Main, [sequence]), default);
        Assert.Equal(clock.Now.AddMinutes(2), review.ExpiresAt);
        Assert.Equal([sequence], review.Eligible);

        clock.Now = review.ExpiresAt;
        var stale = Assert.Throws<ManagementException>(() => removal.Remove(
            new ConfirmRemoval(review.ReviewId, queue, Subqueue.Main, queue.Name), default));
        Assert.Equal(ManagementError.StaleTarget, stale.Error);
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
