using System.Text.Json;
using ModelContextProtocol.Protocol;
using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class DiagnosticContractTests
{
    [Fact]
    public async Task Discovery_exposes_only_the_read_only_diagnostics_even_when_offline()
    {
        await using var broker = TestBroker.Create();
        await using var host = await McpHost.StartAsync(broker.Instance);
        var tools = await host.Client.ListToolsAsync();
        Assert.Equal(
            ["get_activity", "get_entity", "get_message_counts", "get_metrics", "get_missing_entities", "get_namespace",
             "inspect_dead_letter_attempts", "inspect_dead_letters", "list_entities", "list_waiting_entities",
             "peek_messages", "preview_routing", "search_messages", "trace_message"],
            tools.Select(t => t.Name).Order(StringComparer.Ordinal));
        Assert.All(tools, t =>
        {
            Assert.True(t.ProtocolTool.Annotations?.ReadOnlyHint);
            Assert.False(t.ProtocolTool.Annotations?.DestructiveHint);
        });
    }

    [Fact]
    public async Task Reader_only_broker_supports_pagination_and_rejects_cross_tool_and_stale_cursors()
    {
        await using var broker = TestBroker.Create();
        await broker.StartAsync();
        await using var host = await McpHost.StartAsync(broker.Instance);
        var args = new Dictionary<string, object?> { ["kind"] = "Queue", ["name"] = "orders", ["limit"] = 1 };
        var first = Success(await host.Client.CallToolAsync("peek_messages", args));
        Assert.Equal("42", first.GetProperty("items")[0].GetProperty("sequenceNumber").GetString());
        args["cursor"] = Assert.IsType<string>(first.GetProperty("nextCursor").GetString());
        Assert.True((await host.Client.CallToolAsync("search_messages", args)).IsError);
        var second = Success(await host.Client.CallToolAsync("peek_messages", args));
        Assert.Equal("45", second.GetProperty("items")[0].GetProperty("sequenceNumber").GetString());
        Assert.True((await host.Client.CallToolAsync("get_metrics")).IsError);
        Assert.True((await host.Client.CallToolAsync("get_activity")).IsError);
        Assert.True((await host.Client.CallToolAsync("get_missing_entities")).IsError);
        Assert.True((await host.Client.CallToolAsync("inspect_dead_letter_attempts",
            new Dictionary<string, object?> { ["kind"] = "Queue", ["name"] = "orders", ["sequenceNumber"] = "1" })).IsError);

        await broker.StopAsync();
        Assert.True((await host.CallGetNamespaceAsync()).IsError);
        await broker.StartAsync();
        await host.GetNamespaceAsync();
        Assert.True((await host.Client.CallToolAsync("peek_messages", args)).IsError);
    }

    [Fact]
    public async Task Empty_search_page_resumes_at_the_first_unscanned_sequence_without_rounding()
    {
        await using var broker = TestBroker.Create();
        await broker.StartAsync();
        var rows = broker.Probe.Examples.Messages;
        rows.Clear();
        for (int i = 1; i <= MessageSearchOperations.MaxScanned; i++)
        {
            rows.Add(ManagementExamples.Example(ManagementExamples.Orders, i));
        }

        var match = ManagementExamples.Example(ManagementExamples.Orders, 9007199254740993L);
        rows.Add(match with { Summary = match.Summary with { MessageId = "last" } });
        await using var host = await McpHost.StartAsync(broker.Instance);
        var args = new Dictionary<string, object?>
        {
            ["kind"] = "Queue", ["name"] = "orders", ["messageId"] = "last"
        };
        var first = Success(await host.Client.CallToolAsync("search_messages", args));
        Assert.Empty(first.GetProperty("items").EnumerateArray());
        args["cursor"] = Assert.IsType<string>(first.GetProperty("nextCursor").GetString());
        args["messageId"] = "changed";
        Assert.True((await host.Client.CallToolAsync("search_messages", args)).IsError);
        args["messageId"] = "last";
        var next = Success(await host.Client.CallToolAsync("search_messages", args));
        Assert.Equal("9007199254740993", next.GetProperty("items")[0].GetProperty("sequenceNumber").GetString());
    }

    [Fact]
    public async Task Byte_limited_pages_preserve_every_sequence_exactly_once()
    {
        await using var broker = TestBroker.Create();
        await broker.StartAsync();
        var rows = broker.Probe.Examples.Messages;
        rows.Clear();
        for (int i = 1; i <= 50; i++)
        {
            var row = ManagementExamples.Example(ManagementExamples.Orders, i);
            rows.Add(row with { Summary = row.Summary with { Subject = new string('\u2603', i == 1 ? 40000 : 512) } });
        }

        await using var host = await McpHost.StartAsync(broker.Instance);
        var args = new Dictionary<string, object?> { ["kind"] = "Queue", ["name"] = "orders", ["limit"] = 50 };
        var seen = new List<string?>();
        do
        {
            var response = await host.Client.CallToolAsync("peek_messages", args);
            var page = Success(response);
            Assert.InRange(JsonSerializer.SerializeToUtf8Bytes(response).Length, 1, 32 * 1024);
            var items = page.GetProperty("items");
            if (seen.Count == 0)
            {
                Assert.True(items[0].GetProperty("headersOmitted").GetBoolean());
            }
            Assert.InRange(items.GetArrayLength(), 1, 50);
            seen.AddRange(items.EnumerateArray().Select(item => item.GetProperty("sequenceNumber").GetString()));
            Assert.True(seen.Count <= 50);
            args["cursor"] = page.TryGetProperty("nextCursor", out var next) ? next.GetString() : null;
        } while (args["cursor"] is not null);

        Assert.Equal(Enumerable.Range(1, 50).Select(i => i.ToString(System.Globalization.CultureInfo.InvariantCulture)), seen);
    }

    [Fact]
    public async Task Deadline_cancels_a_stalled_read_and_leaves_the_host_usable()
    {
        await using var broker = TestBroker.Create();
        await broker.StartAsync();
        await using var host = await McpHost.StartAsync(broker.Instance);
        broker.Probe.BeginBlocking();
        var reply = await host.CallGetNamespaceAsync().WaitAsync(TimeSpan.FromSeconds(12));
        Assert.True(reply.IsError);
        await broker.Probe.Cancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
        broker.Probe.StopBlocking();
        await host.GetNamespaceAsync();
        Assert.Equal(2, broker.Probe.Calls);
    }

    private static JsonElement Success(CallToolResult result)
    {
        Assert.False(result.IsError == true, McpTestProtocol.Text(result));
        return Assert.IsType<JsonElement>(result.StructuredContent);
    }
}
