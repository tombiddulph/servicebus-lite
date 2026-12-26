using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;
using static ServiceBusLite.Management.FaultOperation;
using static ServiceBusLite.Management.FaultType;

namespace ServiceBusLite.Management.Tests;

public sealed class FaultInjectionChannelTests
{
    private static string NewInstance() => $"fc-{Guid.NewGuid():N}"[..16];

    [Fact]
    public async Task Disabled_channel_does_not_advertise_or_expose_fault_management()
    {
        var instance = NewInstance();
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = new ManagementExamples()
        });
        Assert.Equal(LocalManagementCapabilities.Reader, server.Capabilities);
        await using var client = await LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = instance,
            Capability = server.Capability
        });
        Assert.False(client.Capabilities.HasFlag(LocalManagementCapabilities.FaultInjection));
        Assert.Throws<NotSupportedException>(() => client.GetRules());
        Assert.Throws<NotSupportedException>(() =>
            ((IFaultManager)client).AddRule(new SaveFaultRule(null, "orders", Send, ServerBusy)));
        Assert.Throws<NotSupportedException>(() => client.RemoveRule("missing"));
        Assert.Throws<NotSupportedException>(() => client.ClearRules());
    }

    [Fact]
    public async Task Enabled_channel_advertises_and_round_trips_fault_rules()
    {
        var instance = NewInstance();
        var services = new LocalTestServices();
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = services
        });
        Assert.True(server.Capabilities.HasFlag(LocalManagementCapabilities.FaultInjection));
        await using var client = await LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = instance,
            Capability = server.Capability
        });
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.FaultInjection));
        var faults = client;
        Assert.Empty(faults.GetRules().Rules);

        FaultRuleSet added = faults.AddRule(new SaveFaultRule("send-busy", "Orders", Send, ServerBusy,
            Probability: 0.25, MaxTriggers: 2));
        FaultRule rule = Assert.Single(added.Rules);
        Assert.Equal("send-busy", rule.Id);
        Assert.Equal("orders", rule.EntityPath);
        Assert.Equal(Send, rule.Operation);
        Assert.Equal(ServerBusy, rule.Type);
        Assert.Equal(0.25, rule.Probability);
        Assert.Equal(2, rule.MaxTriggers);
        Assert.Equal(0, rule.TriggeredCount);
        FaultRuleSet listed = faults.GetRules();
        Assert.True(listed.Enabled);
        Assert.Equal(rule, Assert.Single(listed.Rules));

        var latency = faults.AddRule(new SaveFaultRule(null, null, Receive, Latency,
            DelayMilliseconds: 250));
        Assert.Equal(2, latency.Rules.Count);
        FaultRuleSet removed = faults.RemoveRule("send-busy");
        Assert.Single(removed.Rules);
        ManagementException missing = Assert.Throws<ManagementException>(() => faults.RemoveRule("send-busy"));
        Assert.Equal(ManagementError.NotFound, missing.Error);

        Assert.Empty(faults.ClearRules().Rules);
        Assert.Empty(services.GetRules().Rules);
        FaultRuleValidation.Validate(new SaveFaultRule(null, "Orders", Send, ServerBusy));
        Assert.Throws<ArgumentException>(() => faults.AddRule(new SaveFaultRule(null, null, Send, ServerBusy,
            DelayMilliseconds: 5)));
    }
}
