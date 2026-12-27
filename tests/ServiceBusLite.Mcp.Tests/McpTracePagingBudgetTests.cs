using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class McpTracePagingBudgetTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task Trace_pages_budget_trimmed_fanout_and_related_sends_and_rejects_stale_cursors()
    {
        string subscriptions = string.Join(",", Enumerable.Range(0, 90).Select(i =>
            $"{{\"Name\":\"depot-{i:D3}-{new string('x', 90)}\"}}"));
        string config = "{\"UserConfig\":{\"Namespaces\":[{\"Name\":\"paging\",\"Queues\":[{\"Name\":\"other\"}],\"Topics\":[{\"Name\":\"parcels\",\"Subscriptions\":[" + subscriptions + "]}]}]}}";
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(config), _ => { });
        int port = FreePort();
        using var amqp = new AmqpHost(port, store);
        amqp.Start();
        var reader = amqp.CreateManagementReader(configFile: true);
        var activity = (IActivityReader)reader;
        var capture = (IActivityCapture)reader;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("parcels");
        await using var relatedSender = client.CreateSender("other");
        await using var receiver = client.CreateReceiver("parcels", $"depot-089-{new string('x', 90)}");
        await sender.SendMessageAsync(new ServiceBusMessage("body") { MessageId = "large-trace", CorrelationId = "shared" });
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(received);
        await receiver.CompleteMessageAsync(received);
        for (int i = 0; i < 30; i++)
        {
            await relatedSender.SendMessageAsync(new ServiceBusMessage("body") { MessageId = $"related-{i}", CorrelationId = "shared" });
        }
        string instance = "sbl-paging-" + Guid.NewGuid().ToString("N")[..10];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true, Instance = instance, Reader = reader, ActivityReader = activity
        });
        await using var host = await McpHost.StartAsync(instance);
        var initialCall = await host.CallToolAsync("trace_message", new Dictionary<string, object?>
        {
            ["messageId"] = "large-trace", ["summaryOnly"] = true
        }).WaitAsync(Timeout);
        JsonElement summary = McpDiagnostics.AssertSuccess(initialCall);
        var summaryLifecycle = summary.GetProperty("lifecycle");
        Assert.Equal("Incomplete", summaryLifecycle.GetProperty("state").GetString());
        Assert.True(summaryLifecycle.GetProperty("incomplete").GetBoolean());
        Assert.Equal(JsonValueKind.Null, summaryLifecycle.GetProperty("evidence").ValueKind);
        string eventCursor = summary.GetProperty("eventCursor").GetString()!;
        string originalEventCursor = eventCursor;
        string relatedCursor = summary.GetProperty("relatedCursor").GetString()!;
        long snapshot = long.Parse(summary.GetProperty("latestPosition").GetString()!, CultureInfo.InvariantCulture);
        var broker = Guid.Parse(summary.GetProperty("brokerInstanceId").GetString()!);
        var publication = Guid.Parse(summary.GetProperty("target").GetProperty("publicationId").GetString()!);
        var expected = activity.TraceMessage(new MessageTraceQuery(BrokerInstanceId: broker, PublicationId: publication,
            MaxEvents: 256, MaxRelated: 50, SnapshotPosition: snapshot, SnapshotMissingThrough: 0));
        Assert.True(expected.BrokerObservedEvents.Count > 90);
        Assert.Equal(30, expected.RetainedRelatedCount);
        await relatedSender.SendMessageAsync(new ServiceBusMessage("late") { MessageId = "late", CorrelationId = "shared" });
        var positions = new List<long>();
        bool budgetTrimmed = false;
        string? next = eventCursor;
        int pages = 0;
        while (next is not null)
        {
            Assert.True(++pages < 100);
            var call = await host.CallToolAsync("trace_message", new Dictionary<string, object?>
            {
                ["messageId"] = "large-trace", ["eventCursor"] = next, ["limit"] = 100
            }).WaitAsync(Timeout);
            Assert.InRange(McpDiagnostics.SerializedLength(call), 1, 32 * 1024);
            JsonElement page = McpDiagnostics.AssertSuccess(call);
            bool trimmed = page.GetProperty("eventTruncationReason").GetString() == "responseBudget";
            budgetTrimmed |= trimmed;
            var lifecycle = page.GetProperty("lifecycle");
            if (trimmed || page.GetProperty("eventsTruncated").GetBoolean())
            {
                Assert.Equal("Incomplete", lifecycle.GetProperty("state").GetString());
                Assert.True(lifecycle.GetProperty("incomplete").GetBoolean());
                Assert.Equal(JsonValueKind.Null, lifecycle.GetProperty("evidence").ValueKind);
            }
            else
            {
                Assert.Equal("Completed", lifecycle.GetProperty("state").GetString());
                Assert.True(lifecycle.GetProperty("incomplete").GetBoolean());
                Assert.Equal("Completed", lifecycle.GetProperty("evidence").GetProperty("result").GetString());
                Assert.Contains("original snapshot", lifecycle.GetProperty("explanation").GetString(), StringComparison.Ordinal);
                Assert.Contains("preceding pages", lifecycle.GetProperty("explanation").GetString(), StringComparison.Ordinal);
            }
            positions.AddRange(page.GetProperty("brokerObservedEvents").EnumerateArray().Select(item =>
                long.Parse(item.GetProperty("position").GetString()!, CultureInfo.InvariantCulture)));
            next = page.GetProperty("eventCursor").GetString();
        }
        Assert.True(budgetTrimmed);
        Assert.Equal(expected.BrokerObservedEvents.Select(item => item.Position), positions);
        Assert.Equal(positions.Count, positions.Distinct().Count());
        Assert.Equal("Completed", expected.BrokerObservedEvents[^1].Result);
        var relatedIds = new List<Guid>();
        next = relatedCursor;
        pages = 0;
        while (next is not null)
        {
            Assert.True(++pages < 100);
            var call = await host.CallToolAsync("trace_message", new Dictionary<string, object?>
            {
                ["messageId"] = "large-trace", ["relatedCursor"] = next, ["relatedLimit"] = 7
            }).WaitAsync(Timeout);
            Assert.InRange(McpDiagnostics.SerializedLength(call), 1, 32 * 1024);
            JsonElement page = McpDiagnostics.AssertSuccess(call);
            var lifecycle = page.GetProperty("lifecycle");
            Assert.Equal("Incomplete", lifecycle.GetProperty("state").GetString());
            Assert.True(lifecycle.GetProperty("incomplete").GetBoolean());
            Assert.Equal(JsonValueKind.Null, lifecycle.GetProperty("evidence").ValueKind);
            relatedIds.AddRange(page.GetProperty("relatedSends").EnumerateArray().Select(item =>
                Guid.Parse(item.GetProperty("summary").GetProperty("publicationId").GetString()!)));
            next = page.GetProperty("relatedCursor").GetString();
        }
        Assert.True(pages > 1);
        Assert.Equal(expected.RelatedSends.Select(item => item.Summary.PublicationId), relatedIds);
        Assert.Equal(relatedIds.Count, relatedIds.Distinct().Count());
        var mismatch = await host.CallToolAsync("trace_message", new Dictionary<string, object?>
        {
            ["messageId"] = "different", ["eventCursor"] = originalEventCursor
        }).WaitAsync(Timeout);
        Assert.True(mismatch.IsError);
        Assert.Contains("invalid_input", McpTestProtocol.Text(mismatch), StringComparison.Ordinal);
        var wrongStream = await host.CallToolAsync("trace_message", new Dictionary<string, object?>
        {
            ["messageId"] = "large-trace", ["relatedCursor"] = originalEventCursor
        }).WaitAsync(Timeout);
        Assert.True(wrongStream.IsError);
        Assert.Contains("invalid_input", McpTestProtocol.Text(wrongStream), StringComparison.Ordinal);
        using var restartedStore = new QueueMetadataStore();
        restartedStore.SeedQueues(ConfigJsonParser.Parse(config), _ => { });
        using var restartedBroker = new AmqpHost(FreePort(), restartedStore);
        restartedBroker.Start();
        var restartedReader = restartedBroker.CreateManagementReader(configFile: true);
        string restartedInstance = "sbl-restart-" + Guid.NewGuid().ToString("N")[..10];
        await using var restartedServer = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true, Instance = restartedInstance, Reader = restartedReader, ActivityReader = (IActivityReader)restartedReader
        });
        await using var restartedHost = await McpHost.StartAsync(restartedInstance);
        var restarted = await restartedHost.CallToolAsync("trace_message", new Dictionary<string, object?>
        {
            ["messageId"] = "large-trace", ["eventCursor"] = originalEventCursor
        }).WaitAsync(Timeout);
        Assert.True(restarted.IsError);
        Assert.Contains("trace_snapshot_expired", McpTestProtocol.Text(restarted), StringComparison.Ordinal);
        capture.ClearHistory();
        var expired = await host.CallToolAsync("trace_message", new Dictionary<string, object?>
        {
            ["messageId"] = "large-trace", ["eventCursor"] = originalEventCursor
        }).WaitAsync(Timeout);
        Assert.True(expired.IsError);
        Assert.Contains("trace_snapshot_expired", McpTestProtocol.Text(expired), StringComparison.Ordinal);
    }

    private static ServiceBusClient CreateClient(int port) => new(
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=test;UseDevelopmentEmulator=true;",
        new ServiceBusClientOptions { RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) } });

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
