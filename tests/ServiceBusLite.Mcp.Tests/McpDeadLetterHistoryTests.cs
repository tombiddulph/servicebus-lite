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

public sealed class McpDeadLetterHistoryTests
{
    private sealed class TestManualClock(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan delta) => _now = _now.Add(delta);
    }

    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    private const string LabelPrintConfigJson = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "mcp-dlq-attempts",
              "Queues": [
                {
                  "Name": "label-prints",
                  "Properties": {
                    "MaxDeliveryCount": 2,
                    "LockDuration": "PT15S"
                  }
                }
              ]
            }]
          }
        }
        """;

    [Fact]
    public async Task Inspect_dead_letter_attempts_shows_abandon_then_lock_expiry_distinguishes_redrive_flags_gaps_and_omits_secrets()
    {
        var manualClock = new TestManualClock(new DateTimeOffset(2026, 12, 26, 14, 0, 0, TimeSpan.Zero));
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(LabelPrintConfigJson), _ => { });
        int port = FreePort();
        using var amqp = new AmqpHost(port, store, timeProvider: manualClock);
        amqp.Start();

        var reader = amqp.CreateManagementReader(configFile: true);
        var activityReader = (IActivityReader)reader;
        var activityCapture = (IActivityCapture)reader;
        var redrive = (IRedrive)reader;
        activityCapture.SetBodyCapture(true);

        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("label-prints");
        await using var receiver = client.CreateReceiver("label-prints");

        // 1. Send a label print job, abandon attempt 1, let attempt 2 lock expire -> MaxDeliveryCountExceeded.
        await sender.SendMessageAsync(new ServiceBusMessage(McpSentinels.Body)
        {
            MessageId = "label-job-101",
            CorrelationId = "order-101",
            Subject = "LabelPrintJob",
            ApplicationProperties =
            {
                [McpSentinels.PropertyName] = McpSentinels.PropertyValue
            }
        });

        ServiceBusReceivedMessage? attempt1 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(attempt1);
        string attempt1LockToken = attempt1.LockToken;
        manualClock.Advance(TimeSpan.FromSeconds(2));
        await receiver.AbandonMessageAsync(attempt1);

        ServiceBusReceivedMessage? attempt2 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(attempt2);
        string attempt2LockToken = attempt2.LockToken;
        manualClock.Advance(TimeSpan.FromSeconds(16));

        var queueEntity = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var countsBefore = await reader.GetCountsAsync(queueEntity, default);
        Assert.Equal(1, countsBefore.DeadLetter);

        var instance = "sbl-dlm-" + Guid.NewGuid().ToString("N")[..10];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = reader,
            ActivityReader = activityReader
        });
        await using var host = await McpHost.StartAsync(instance);
        string[] secrets =
        [
            McpSentinels.Body,
            McpSentinels.Description,
            McpSentinels.PropertyName,
            McpSentinels.PropertyValue,
            attempt1LockToken,
            attempt2LockToken,
            server.Capability
        ];

        // 2. Sample dead letters via inspect_dead_letters: backwards-compatible + exposes sampleSequenceNumbers.
        var summaryCall = await host.CallToolAsync("inspect_dead_letters",
            ToolArguments.DeadLetters("Queue", "label-prints")).WaitAsync(Timeout);
        Assert.InRange(McpDiagnostics.SerializedLength(summaryCall), 1, 32 * 1024);
        McpDiagnostics.AssertSafeText(McpTestProtocol.Text(summaryCall), secrets);
        JsonElement summary = McpDiagnostics.AssertSuccess(summaryCall);
        Assert.Equal(1, summary.GetProperty("sampledCount").GetInt32());
        JsonElement reasonRow = Assert.Single(summary.GetProperty("reasons").EnumerateArray());
        Assert.Equal("MaxDeliveryCountExceeded", reasonRow.GetProperty("reason").GetString());
        string sampledSeq = Assert.Single(reasonRow.GetProperty("sampleSequenceNumbers").EnumerateArray()).GetString()!;
        Assert.Equal("1", sampledSeq);

        // 3. Drill down via inspect_dead_letter_attempts on DLQ #1.
        var attemptsCall = await host.CallToolAsync("inspect_dead_letter_attempts", new Dictionary<string, object?>
        {
            ["kind"] = "Queue",
            ["name"] = "label-prints",
            ["sequenceNumber"] = sampledSeq
        }).WaitAsync(Timeout);
        Assert.InRange(McpDiagnostics.SerializedLength(attemptsCall), 1, 32 * 1024);
        McpDiagnostics.AssertSafeText(McpTestProtocol.Text(attemptsCall), secrets);
        JsonElement detail = McpDiagnostics.AssertSuccess(attemptsCall);

        Assert.Equal("Complete", detail.GetProperty("status").GetString());
        Assert.True(detail.GetProperty("captureEnabled").GetBoolean());
        Assert.Equal("Original", detail.GetProperty("sample").GetProperty("origin").GetString());
        Assert.True(detail.GetProperty("sample").GetProperty("existsInDeadLetterQueue").GetBoolean());
        Assert.Equal("MaxDeliveryCountExceeded", detail.GetProperty("sample").GetProperty("deadLetterReason").GetString());

        JsonElement attempts = detail.GetProperty("attempts");
        Assert.Equal(2, attempts.GetArrayLength());
        Assert.Equal(1, attempts[0].GetProperty("attemptNumber").GetInt32());
        Assert.Equal("Abandoned", attempts[0].GetProperty("outcome").GetString());
        Assert.False(attempts[0].GetProperty("ledToDeadLetter").GetBoolean());
        Assert.False(string.IsNullOrEmpty(attempts[0].GetProperty("deliveredAtUtc").GetString()));
        Assert.False(string.IsNullOrEmpty(attempts[0].GetProperty("settledAtUtc").GetString()));

        Assert.Equal(2, attempts[1].GetProperty("attemptNumber").GetInt32());
        Assert.Equal("LockExpired", attempts[1].GetProperty("outcome").GetString());
        Assert.True(attempts[1].GetProperty("ledToDeadLetter").GetBoolean());
        Assert.False(string.IsNullOrEmpty(attempts[1].GetProperty("deliveredAtUtc").GetString()));
        Assert.False(string.IsNullOrEmpty(attempts[1].GetProperty("settledAtUtc").GetString()));

        // Verify DLQ message remained untouched after both MCP reads.
        var countsAfter = await reader.GetCountsAsync(queueEntity, default);
        Assert.Equal(1, countsAfter.DeadLetter);
        var dlqPage = await reader.ListMessagesAsync(new(queueEntity, Subqueue.DeadLetter), default);
        Assert.Equal(1, Assert.Single(dlqPage.Items).Key.SequenceNumber);

        // 4. Redrive DLQ #1 back to label-prints and dead-letter again via two abandons -> DLQ #2.
        await redrive.RedriveAsync(
            new RedriveRequest(
                new MessageKey(queueEntity, Subqueue.DeadLetter, 1),
                new SendRequest(queueEntity, "redriven-body"u8.ToArray(), MessageId: "label-job-101",
                    CorrelationId: "order-101", Subject: "LabelPrintJob"),
                queueEntity.Name),
            default);

        ServiceBusReceivedMessage? r1 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(r1);
        await receiver.AbandonMessageAsync(r1);
        ServiceBusReceivedMessage? r2 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(r2);
        await receiver.AbandonMessageAsync(r2);

        var redrivenCall = await host.CallToolAsync("inspect_dead_letter_attempts", new Dictionary<string, object?>
        {
            ["kind"] = "Queue",
            ["name"] = "label-prints",
            ["sequenceNumber"] = "2"
        }).WaitAsync(Timeout);
        Assert.InRange(McpDiagnostics.SerializedLength(redrivenCall), 1, 32 * 1024);
        McpDiagnostics.AssertSafeText(McpTestProtocol.Text(redrivenCall), secrets);
        JsonElement redriven = McpDiagnostics.AssertSuccess(redrivenCall);

        Assert.Equal("Redrive", redriven.GetProperty("sample").GetProperty("origin").GetString());
        Assert.Equal(
            ["Abandoned", "Abandoned"],
            redriven.GetProperty("attempts").EnumerateArray().Select(a => a.GetProperty("outcome").GetString()));

        JsonElement relatedOriginal = Assert.Single(redriven.GetProperty("relatedDeliveries").EnumerateArray());
        Assert.Equal("OriginalDelivery", relatedOriginal.GetProperty("relationship").GetString());
        Assert.Equal(
            ["Abandoned", "LockExpired"],
            relatedOriginal.GetProperty("attempts").EnumerateArray().Select(a => a.GetProperty("outcome").GetString()));

        // 5. Clear history and disable capture: missing history must be flagged with zero inferred causes.
        activityCapture.ClearHistory();
        activityCapture.SetCapture(false);

        var missingCall = await host.CallToolAsync("inspect_dead_letter_attempts", new Dictionary<string, object?>
        {
            ["kind"] = "Queue",
            ["name"] = "label-prints",
            ["sequenceNumber"] = "2"
        }).WaitAsync(Timeout);
        McpDiagnostics.AssertSafeText(McpTestProtocol.Text(missingCall), secrets);
        JsonElement missing = McpDiagnostics.AssertSuccess(missingCall);
        Assert.Equal("Unavailable", missing.GetProperty("status").GetString());
        Assert.False(missing.GetProperty("captureEnabled").GetBoolean());
        Assert.True(missing.GetProperty("sample").GetProperty("existsInDeadLetterQueue").GetBoolean());
        Assert.Empty(missing.GetProperty("attempts").EnumerateArray());
        Assert.Contains(missing.GetProperty("gaps").EnumerateArray(),
            g => g.GetProperty("kind").GetString() == "CaptureDisabled");
        Assert.Contains(missing.GetProperty("gaps").EnumerateArray(),
            g => g.GetProperty("kind").GetString() == "HistoryEvicted");
        Assert.Contains(missing.GetProperty("gaps").EnumerateArray(),
            g => g.GetProperty("kind").GetString() == "HistoryUnavailable");
        Assert.Contains(missing.GetProperty("notes").EnumerateArray(),
            n => n.GetProperty("kind").GetString() == "CauseNotInferredFromCount");

        // 6. Invalid inputs fail safely.
        var badKind = await host.CallToolAsync("inspect_dead_letter_attempts", new Dictionary<string, object?>
        {
            ["kind"] = "Topic",
            ["name"] = "label-prints",
            ["sequenceNumber"] = "1"
        }).WaitAsync(Timeout);
        McpDiagnostics.AssertSafeError(badKind, secrets);

        var badSeq = await host.CallToolAsync("inspect_dead_letter_attempts", new Dictionary<string, object?>
        {
            ["kind"] = "Queue",
            ["name"] = "label-prints",
            ["sequenceNumber"] = "0"
        }).WaitAsync(Timeout);
        McpDiagnostics.AssertSafeError(badSeq, secrets);
    }

    private static ServiceBusClient CreateClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=test;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
