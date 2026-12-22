using Azure.Messaging.ServiceBus;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class EmbeddedHostTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ParallelHostsHaveIndependentQueues()
    {
        var hosts = await Task.WhenAll(Enumerable.Range(0, 2).Select(_ =>
            ServiceBusLiteHost.StartAsync()));
        await using var first = hosts[0];
        await using var second = hosts[1];
        await Task.WhenAll(hosts.Select(h => h.Administration.CreateQueueAsync("orders")));
        await using var client = first.CreateClient();
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("private"));
        await using var other = second.CreateClient();
        await using var receiver = other.CreateReceiver("orders");
        Assert.Null(await receiver.PeekMessageAsync());
        await second.DisposeAsync();
        Assert.Throws<ObjectDisposedException>(() => second.CreateClient());
        await using var own = client.CreateReceiver("orders");
        Assert.Equal("private", (await own.PeekMessageAsync()).Body.ToString());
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
                await host.Administration.CreateQueueAsync("orders");
                await using var client = host.CreateClient();
                await using var sender = client.CreateSender("orders");
                await sender.SendMessageAsync(new ServiceBusMessage("persisted"));
            }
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
}
