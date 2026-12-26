using System.Text.Json;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class ManualClockObservationTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    [Fact]
    public async Task Get_namespace_observes_clock_mode_and_broker_time_without_exposing_clock_mutation_tools()
    {
        var initialUtc = new DateTimeOffset(2026, 12, 26, 8, 0, 0, TimeSpan.Zero);
        var clock = new FakeClockManager(initialUtc);
        await using var broker = TestBroker.Create(fullCapabilities: true);
        await broker.StartAsync(
            version: "clock-test",
            storageMode: "in-memory",
            ready: true,
            clockMode: BrokerClockMode.Manual,
            brokerUtcNow: initialUtc,
            clockManager: clock);
        clock.OnAdvance = updated => broker.Probe.Summary = broker.Probe.Summary with { BrokerUtcNow = updated };

        await using var host = await McpHost.StartAsync(broker.Instance);

        var tools = await host.Client.ListToolsAsync().AsTask().WaitAsync(Timeout);
        Assert.DoesNotContain(tools, tool =>
            tool.Name.Contains("clock", StringComparison.OrdinalIgnoreCase) ||
            tool.Name.Contains("time", StringComparison.OrdinalIgnoreCase) ||
            tool.Name.Contains("advance", StringComparison.OrdinalIgnoreCase));
        Assert.All(tools, tool =>
        {
            Assert.True(tool.ProtocolTool.Annotations?.ReadOnlyHint);
            Assert.False(tool.ProtocolTool.Annotations?.DestructiveHint);
        });

        JsonElement before = await host.GetNamespaceAsync();
        Assert.Equal("manual", before.GetProperty("clockMode").GetString());
        Assert.Equal(initialUtc, before.GetProperty("brokerUtcNow").GetDateTimeOffset());

        // Advance out-of-band via the local management channel; MCP observes the updated broker UTC time.
        await using var control = await LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = broker.Instance,
            Capability = broker.Capability
        });
        Assert.True(control.Capabilities.HasFlag(LocalManagementCapabilities.ManualClock));
        BrokerClockStatus advanced = control.Advance(TimeSpan.FromDays(1));
        Assert.Equal(initialUtc.AddDays(1), advanced.UtcNow);

        JsonElement after = await host.GetNamespaceAsync();
        Assert.Equal("manual", after.GetProperty("clockMode").GetString());
        Assert.Equal(initialUtc.AddDays(1), after.GetProperty("brokerUtcNow").GetDateTimeOffset());
    }

    [Fact]
    public async Task Get_namespace_reports_system_clock_mode_by_default()
    {
        await using var broker = TestBroker.Create();
        await broker.StartAsync();
        await using var host = await McpHost.StartAsync(broker.Instance);

        JsonElement root = await host.GetNamespaceAsync();
        Assert.Equal("system", root.GetProperty("clockMode").GetString());
        Assert.Equal(JsonValueKind.String, root.GetProperty("brokerUtcNow").ValueKind);
    }

    private sealed class FakeClockManager(DateTimeOffset start) : IBrokerClockManager
    {
        private readonly Lock _gate = new();
        private DateTimeOffset _now = start;

        public Action<DateTimeOffset>? OnAdvance { get; set; }

        public BrokerClockStatus GetClock()
        {
            lock (_gate)
            {
                return new BrokerClockStatus(BrokerClockMode.Manual, _now);
            }
        }

        public BrokerClockStatus Advance(TimeSpan elapsed)
        {
            BrokerClockValidation.ValidateAdvance(elapsed);
            DateTimeOffset updated;
            lock (_gate)
            {
                _now = _now.Add(elapsed);
                updated = _now;
            }

            OnAdvance?.Invoke(updated);
            return new BrokerClockStatus(BrokerClockMode.Manual, updated);
        }
    }
}
