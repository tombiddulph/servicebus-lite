using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Management.Tests;

public sealed class MissingEntitiesChannelTests
{
    [Fact]
    public async Task Missing_entities_snapshot_round_trips_over_local_management_channel()
    {
        var instance = "miss" + Guid.NewGuid().ToString("N")[..12];
        var firstSeen = ManagementExamples.Now.AddMinutes(-2);
        var lastSeen = ManagementExamples.Now.AddMinutes(-1);
        var resolvedAt = ManagementExamples.Now;
        var services = new LocalTestServices
        {
            MissingEntities = new MissingEntitiesSnapshot(
            [
                new MissingEntityReport(
                    MissingEntityOperation.AdminLookup,
                    MissingEntityType.Unknown,
                    "sorting-west",
                    firstSeen,
                    lastSeen,
                    Count: 2,
                    Resolved: false),
                new MissingEntityReport(
                    MissingEntityOperation.AmqpReceiverAttach,
                    MissingEntityType.Subscription,
                    "parcels/Subscriptions/west",
                    firstSeen,
                    lastSeen,
                    Count: 1,
                    Resolved: true,
                    ResolvedAtUtc: resolvedAt)
            ],
            IsTruncated: true,
            Capacity: 128)
        };

        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = services,
            ActivityReader = services
        });
        await using var client = await LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = instance,
            Capability = server.Capability
        });

        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => client.GetMissingEntitiesAsync(cancelled.Token));

        MissingEntitiesSnapshot snapshot = client.GetMissingEntities();
        var response = await client.GetMissingEntitiesAsync(CancellationToken.None);
        Assert.Equal(snapshot.Items, response.Items);
        Assert.True(snapshot.IsTruncated);
        Assert.Equal(128, snapshot.Capacity);
        Assert.Equal(2, snapshot.Items.Count);

        MissingEntityReport first = snapshot.Items[0];
        Assert.Equal(MissingEntityOperation.AdminLookup, first.Operation);
        Assert.Equal(MissingEntityType.Unknown, first.EntityType);
        Assert.Equal("sorting-west", first.Target);
        Assert.Equal(firstSeen, first.FirstSeenUtc);
        Assert.Equal(lastSeen, first.LastSeenUtc);
        Assert.Equal(2, first.Count);
        Assert.False(first.Resolved);
        Assert.Null(first.ResolvedAtUtc);

        MissingEntityReport second = snapshot.Items[1];
        Assert.Equal(MissingEntityOperation.AmqpReceiverAttach, second.Operation);
        Assert.Equal(MissingEntityType.Subscription, second.EntityType);
        Assert.Equal("parcels/Subscriptions/west", second.Target);
        Assert.True(second.Resolved);
        Assert.Equal(resolvedAt, second.ResolvedAtUtc);
    }

    [Fact]
    public async Task Missing_entities_requires_activity_capability()
    {
        var instance = "miss" + Guid.NewGuid().ToString("N")[..12];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = new ManagementExamples()
        });
        await using var client = await LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = instance,
            Capability = server.Capability
        });

        Assert.Throws<NotSupportedException>(() => client.GetMissingEntities());
    }
}
