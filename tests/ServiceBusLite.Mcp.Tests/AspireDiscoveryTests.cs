using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class AspireDiscoveryTests
{
    [Fact]
    public async Task Stdio_host_discovers_and_reconnects_after_instance_changes()
    {
        var directory = Path.Combine(Path.GetTempPath(), "apphost with spaces " + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        try
        {
            var identity = AspireManagementIdentity.Create(directory, "bus");
            await using var first = TestBroker.Create();
            first.DiscoveryIdentity = identity;
            await first.StartAsync("first");
            await using var host = await McpHost.StartDiscoveredAsync(directory, "bus");
            Assert.Equal("first", (await host.GetNamespaceAsync()).GetProperty("version").GetString());
            await first.StopAsync();
            McpTestProtocol.AssertError(await host.CallGetNamespaceAsync());
            await using var second = TestBroker.Create();
            second.DiscoveryIdentity = identity;
            await second.StartAsync("second");
            Assert.Equal("second", (await host.GetNamespaceAsync()).GetProperty("version").GetString());
        }
        finally
        {
            Directory.Delete(directory);
        }
    }

    [Fact]
    public async Task Removes_orphaned_matching_registration_and_reports_stale()
    {
        var identity = AspireManagementIdentity.Create(
            Path.GetTempPath(),
            Guid.NewGuid().ToString("N")
        );
        await using var broker = TestBroker.Create();
        broker.DiscoveryIdentity = identity;
        await broker.StartAsync();
        var path = LocalManagementChannel.GetDescriptorPath(broker.Instance);
        var descriptor = await File.ReadAllBytesAsync(path);
        var sidecar = await File.ReadAllBytesAsync(path + ".aspire");
        await broker.StopAsync();
        await File.WriteAllBytesAsync(path, descriptor);
        await File.WriteAllBytesAsync(path + ".aspire", sidecar);
        try
        {
            var error = await Assert.ThrowsAsync<LocalChannelException>(() =>
                AspireManagementDiscovery.ResolveAsync(identity)
            );
            Assert.Contains("stale", error.Message);
            Assert.False(File.Exists(path));
            Assert.False(File.Exists(path + ".aspire"));
        }
        finally
        {
            File.Delete(path);
            File.Delete(path + ".aspire");
        }
    }

    [Fact]
    public async Task Selects_matching_checkout_and_rejects_ambiguous_instances()
    {
        var root = Path.Combine(
            Path.GetTempPath(),
            "checkout with spaces",
            Guid.NewGuid().ToString("N")
        );
        var identity = AspireManagementIdentity.Create(root, "bus");
        var other = AspireManagementIdentity.Create(root + "-other", "bus");
        await using var first = TestBroker.Create();
        await using var second = TestBroker.Create();
        await using var third = TestBroker.Create();
        first.DiscoveryIdentity = identity;
        second.DiscoveryIdentity = other;
        third.DiscoveryIdentity = identity;
        await first.StartAsync();
        await second.StartAsync();
        Assert.Equal(first.Instance, await AspireManagementDiscovery.ResolveAsync(identity));
        Assert.Equal(second.Instance, await AspireManagementDiscovery.ResolveAsync(other));
        await Assert.ThrowsAsync<LocalChannelException>(() => LocalManagementClient.ConnectAsync(
            new LocalManagementClientOptions { Instance = second.Instance, ExpectedDiscoveryIdentity = identity }));
        await third.StartAsync();
        var error = await Assert.ThrowsAsync<LocalChannelException>(() =>
            AspireManagementDiscovery.ResolveAsync(identity)
        );
        Assert.Contains("Multiple", error.Message);
        Assert.Equal(
            third.Instance,
            await AspireManagementDiscovery.ResolveAsync(identity, third.Instance)
        );
        await Assert.ThrowsAsync<LocalChannelException>(() =>
            AspireManagementDiscovery.ResolveAsync(identity, second.Instance)
        );
        await first.StopAsync();
        Assert.Equal(third.Instance, await AspireManagementDiscovery.ResolveAsync(identity));
    }

    [Fact]
    public async Task Rejects_missing_and_reconnects_after_restart()
    {
        var identity = AspireManagementIdentity.Create(
            Path.GetTempPath(),
            Guid.NewGuid().ToString("N")
        );
        await Assert.ThrowsAsync<LocalChannelException>(() =>
            AspireManagementDiscovery.ResolveAsync(identity)
        );
        await using var first = TestBroker.Create();
        first.DiscoveryIdentity = identity;
        await first.StartAsync();
        Assert.Equal(first.Instance, await AspireManagementDiscovery.ResolveAsync(identity));
        await first.StopAsync();
        await using var next = TestBroker.Create();
        next.DiscoveryIdentity = identity;
        await next.StartAsync();
        Assert.Equal(next.Instance, await AspireManagementDiscovery.ResolveAsync(identity));
    }
}
