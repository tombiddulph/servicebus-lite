using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Management.Tests;

public sealed class ManualClockChannelTests
{
    private static string NewInstance() => $"mc-{Guid.NewGuid():N}"[..16];

    [Fact]
    public async Task Disabled_channel_does_not_advertise_or_expose_manual_clock()
    {
        var instance = NewInstance();
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = new ManagementExamples()
        });
        Assert.False(server.Capabilities.HasFlag(LocalManagementCapabilities.ManualClock));
        await using var client = await LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = instance,
            Capability = server.Capability
        });
        Assert.False(client.Capabilities.HasFlag(LocalManagementCapabilities.ManualClock));
        Assert.Throws<NotSupportedException>(() => client.GetClock());
        Assert.Throws<NotSupportedException>(() => client.Advance(TimeSpan.FromMinutes(1)));
    }

    [Fact]
    public async Task Enabled_channel_advertises_and_advances_manual_clock_forward_only()
    {
        var instance = NewInstance();
        var services = new LocalTestServices();
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = services
        });
        Assert.True(server.Capabilities.HasFlag(LocalManagementCapabilities.ManualClock));
        await using var client = await LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = instance,
            Capability = server.Capability
        });
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.ManualClock));

        BrokerClockStatus initial = client.GetClock();
        Assert.Equal(BrokerClockMode.Manual, initial.Mode);
        Assert.Equal(ManagementExamples.Now, initial.UtcNow);

        Assert.Throws<ArgumentOutOfRangeException>(() => client.Advance(TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => client.Advance(TimeSpan.FromSeconds(-5)));
        Assert.Throws<ArgumentOutOfRangeException>(() => client.Advance(TimeSpan.FromDays(366)));

        BrokerClockStatus advanced = client.Advance(TimeSpan.FromHours(24));
        Assert.Equal(BrokerClockMode.Manual, advanced.Mode);
        Assert.Equal(ManagementExamples.Now.AddHours(24), advanced.UtcNow);

        BrokerSummary summary = await client.GetBrokerAsync(default);
        Assert.Equal(BrokerClockMode.Manual, summary.ClockMode);
        Assert.Equal(ManagementExamples.Now.AddHours(24), summary.BrokerUtcNow);
    }
}
