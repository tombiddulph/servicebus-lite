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

public sealed class McpMessageTraceTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);
    private const string TraceParentOriginal =
        "00-33333333333333333333333333333333-1111111111111111-01";
    private const string TraceParentFollowUp =
        "00-33333333333333333333333333333333-2222222222222222-01";
    private const string SharedTraceId = "33333333333333333333333333333333";

    private const string ParcelScenarioConfigJson = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "mcp-trace",
              "Queues": [
                { "Name": "sorting-work" },
                { "Name": "plain-queue" }
              ],
              "Topics": [
                {
                  "Name": "parcels",
                  "Subscriptions": [
                    {
                      "Name": "sorting",
                      "Properties": { "ForwardTo": "sorting-work" }
                    },
                    {
                      "Name": "tracking"
                    }
                  ]
                },
                {
                  "Name": "routes",
                  "Subscriptions": [
                    { "Name": "dispatch" }
                  ]
                }
              ]
            }]
          }
        }
        """;

    [Fact]
    public async Task Trace_message_follows_parcel_fanout_forwarding_settlement_and_related_route_assigned_without_leaking_payloads()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(ParcelScenarioConfigJson), _ => { });
        int port = FreePort();
        using var amqp = new AmqpHost(port, store);
        amqp.Start();

        var reader = amqp.CreateManagementReader(configFile: true);
        var activityReader = (IActivityReader)reader;
        var activityCapture = (IActivityCapture)reader;
        activityCapture.SetBodyCapture(true);

        await using var client = CreateClient(port);
        await using var parcelsSender = client.CreateSender("parcels");
        await using var routesSender = client.CreateSender("routes");
        await using var sortingReceiver = client.CreateReceiver("sorting-work");
        await using var trackingReceiver = client.CreateReceiver("parcels", "tracking");

        await parcelsSender.SendMessageAsync(
            new ServiceBusMessage(McpSentinels.Body)
            {
                MessageId = "parcel-100",
                CorrelationId = "parcel-corr-100",
                Subject = "ParcelAccepted",
                ApplicationProperties =
                {
                    [McpSentinels.PropertyName] = McpSentinels.PropertyValue,
                    ["traceparent"] = TraceParentOriginal,
                },
            }
        );

        ServiceBusReceivedMessage? sortingMsg = await sortingReceiver.ReceiveMessageAsync(
            TimeSpan.FromSeconds(5)
        );
        Assert.NotNull(sortingMsg);
        await routesSender.SendMessageAsync(
            new ServiceBusMessage(McpSentinels.Body)
            {
                MessageId = "route-200",
                CorrelationId = sortingMsg.CorrelationId,
                Subject = "RouteAssigned",
                ApplicationProperties =
                {
                    [McpSentinels.PropertyName] = McpSentinels.PropertyValue,
                    ["Diagnostic-Id"] = TraceParentFollowUp,
                },
            }
        );
        await sortingReceiver.CompleteMessageAsync(sortingMsg);

        ServiceBusReceivedMessage? trackingMsg = await trackingReceiver.ReceiveMessageAsync(
            TimeSpan.FromSeconds(5)
        );
        Assert.NotNull(trackingMsg);
        await trackingReceiver.DeadLetterMessageAsync(
            trackingMsg,
            "TrackingRejected",
            McpSentinels.Description
        );

        // Two separate messages reusing the same MessageId, plus messages without CorrelationId.
        await using var plainSender = client.CreateSender("plain-queue");
        await plainSender.SendMessageAsync(
            new ServiceBusMessage(McpSentinels.Body)
            {
                MessageId = "reused-id",
                Subject = "FirstReuse",
            }
        );
        await plainSender.SendMessageAsync(
            new ServiceBusMessage(McpSentinels.Body)
            {
                MessageId = "reused-id",
                Subject = "SecondReuse",
            }
        );
        await plainSender.SendMessageAsync(
            new ServiceBusMessage(McpSentinels.Body)
            {
                MessageId = "no-corr-1",
                Subject = "NoCorrelation",
            }
        );

        var instance = "sbl-trc-" + Guid.NewGuid().ToString("N")[..10];
        await using var server = await LocalManagementServer.StartAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = instance,
                Reader = reader,
                ActivityReader = activityReader,
            }
        );
        await using var host = await McpHost.StartAsync(instance);
        string[] secrets =
        [
            McpSentinels.Body,
            McpSentinels.Description,
            McpSentinels.PropertyName,
            McpSentinels.PropertyValue,
            server.Capability,
        ];

        // 1. Resolve ParcelAccepted by (entity, sequenceNumber) from the forwarded queue delivery.
        var byEntitySeqCall = await host.CallToolAsync(
                "trace_message",
                new Dictionary<string, object?>
                {
                    ["kind"] = "Queue",
                    ["name"] = "sorting-work",
                    ["sequenceNumber"] = sortingMsg.SequenceNumber.ToString(
                        System.Globalization.CultureInfo.InvariantCulture
                    ),
                }
            )
            .WaitAsync(Timeout);
        Assert.InRange(McpDiagnostics.SerializedLength(byEntitySeqCall), 1, 32 * 1024);
        McpDiagnostics.AssertSafeText(McpTestProtocol.Text(byEntitySeqCall), secrets);
        JsonElement trace = McpDiagnostics.AssertSuccess(byEntitySeqCall);

        var summaryCall = await host.CallToolAsync(
                "trace_message",
                new Dictionary<string, object?>
                {
                    ["messageId"] = "parcel-100",
                    ["summaryOnly"] = true,
                }
            )
            .WaitAsync(Timeout);
        JsonElement summary = McpDiagnostics.AssertSuccess(summaryCall);
        Assert.Equal(0, summary.GetProperty("returnedEventCount").GetInt32());
        Assert.True(summary.GetProperty("retainedEventCount").GetInt32() > 1);
        string? eventCursor = summary.GetProperty("eventCursor").GetString();
        string? relatedCursor = summary.GetProperty("relatedCursor").GetString();
        Assert.NotNull(eventCursor);
        Assert.NotNull(relatedCursor);
        await plainSender.SendMessageAsync(
            new ServiceBusMessage("later") { MessageId = "late-activity" }
        );
        var positions = new List<long>();
        while (eventCursor is not null)
        {
            var pageCall = await host.CallToolAsync(
                    "trace_message",
                    new Dictionary<string, object?>
                    {
                        ["messageId"] = "parcel-100",
                        ["eventCursor"] = eventCursor,
                        ["limit"] = 1,
                    }
                )
                .WaitAsync(Timeout);
            Assert.InRange(McpDiagnostics.SerializedLength(pageCall), 1, 32 * 1024);
            JsonElement page = McpDiagnostics.AssertSuccess(pageCall);
            positions.AddRange(
                page.GetProperty("brokerObservedEvents")
                    .EnumerateArray()
                    .Select(item =>
                        long.Parse(
                            item.GetProperty("position").GetString()!,
                            System.Globalization.CultureInfo.InvariantCulture
                        )
                    )
            );
            eventCursor = page.GetProperty("eventCursor").GetString();
        }
        Assert.Equal(summary.GetProperty("retainedEventCount").GetInt32(), positions.Count);
        Assert.Equal(positions.Order(), positions);
        Assert.Equal(positions.Count, positions.Distinct().Count());
        var relatedCall = await host.CallToolAsync(
                "trace_message",
                new Dictionary<string, object?>
                {
                    ["messageId"] = "parcel-100",
                    ["relatedCursor"] = relatedCursor,
                    ["relatedLimit"] = 1,
                }
            )
            .WaitAsync(Timeout);
        Assert.Single(
            McpDiagnostics.AssertSuccess(relatedCall).GetProperty("relatedSends").EnumerateArray()
        );
        var mismatchCall = await host.CallToolAsync(
                "trace_message",
                new Dictionary<string, object?>
                {
                    ["messageId"] = "different",
                    ["relatedCursor"] = relatedCursor,
                }
            )
            .WaitAsync(Timeout);
        Assert.True(mismatchCall.IsError);

        Assert.Equal("Resolved", trace.GetProperty("resolution").GetString());
        Assert.Equal(
            "ParcelAccepted",
            trace.GetProperty("target").GetProperty("subject").GetString()
        );
        Assert.Equal(SharedTraceId, trace.GetProperty("target").GetProperty("traceId").GetString());

        JsonElement observed = trace.GetProperty("brokerObservedEvents");
        var observedResults = observed
            .EnumerateArray()
            .Select(e => e.GetProperty("result").GetString())
            .ToArray();
        Assert.Contains("Published", observedResults);
        Assert.Contains("Copied", observedResults);
        Assert.Contains("Forwarded", observedResults);
        Assert.Contains("Delivered", observedResults);
        Assert.Contains("Completed", observedResults);
        Assert.Contains("DeadLettered", observedResults);
        Assert.Contains(observed.EnumerateArray(), e =>
            e.GetProperty("result").GetString() == "Forwarded"
            && e.GetProperty("sourceEntityPath").GetString() == "parcels/Subscriptions/sorting"
            && e.GetProperty("entityPath").GetString() == "sorting-work"
        );
        Assert.Contains(observed.EnumerateArray(), e =>
            e.GetProperty("entityPath").GetString() == "parcels/Subscriptions/tracking"
        );

        JsonElement related = Assert.Single(trace.GetProperty("relatedSends").EnumerateArray());
        Assert.Equal("related", related.GetProperty("relationship").GetString());
        Assert.Equal(
            "RouteAssigned",
            related.GetProperty("summary").GetProperty("subject").GetString()
        );
        JsonElement evidence = related.GetProperty("evidence");
        Assert.Contains(evidence.EnumerateArray(), item =>
            item.GetProperty("kind").GetString() == "CorrelationId"
            && item.GetProperty("value").GetString() == "parcel-corr-100"
        );
        Assert.Contains(evidence.EnumerateArray(), item =>
            item.GetProperty("kind").GetString() == "TraceId"
            && item.GetProperty("value").GetString() == SharedTraceId
        );
        Assert.Contains(trace.GetProperty("notes").EnumerateArray(), note =>
            note.GetProperty("kind").GetString() == "SharedIdDoesNotProveCausality"
        );

        // 2. Reused MessageId reports explicit ambiguity and can be disambiguated by (entity, sequenceNumber).
        var ambiguousCall = await host.CallToolAsync(
                "trace_message",
                new Dictionary<string, object?> { ["messageId"] = "reused-id" }
            )
            .WaitAsync(Timeout);
        McpDiagnostics.AssertSafeText(McpTestProtocol.Text(ambiguousCall), secrets);
        JsonElement ambiguous = McpDiagnostics.AssertSuccess(ambiguousCall);
        Assert.Equal("Ambiguous", ambiguous.GetProperty("resolution").GetString());
        Assert.Equal(2, ambiguous.GetProperty("ambiguousMatches").GetArrayLength());
        Assert.Contains(ambiguous.GetProperty("notes").EnumerateArray(), note =>
            note.GetProperty("kind").GetString() == "AmbiguousMatch"
        );

        var disambiguatedCall = await host.CallToolAsync(
                "trace_message",
                new Dictionary<string, object?>
                {
                    ["entityPath"] = "plain-queue",
                    ["sequenceNumber"] = "1",
                }
            )
            .WaitAsync(Timeout);
        JsonElement disambiguated = McpDiagnostics.AssertSuccess(disambiguatedCall);
        Assert.Equal("Resolved", disambiguated.GetProperty("resolution").GetString());
        Assert.Equal(
            "FirstReuse",
            disambiguated.GetProperty("target").GetProperty("subject").GetString()
        );
        Assert.Empty(disambiguated.GetProperty("relatedSends").EnumerateArray());

        // 3. Missing CorrelationId is explicitly reported with zero false links.
        var missingCorrCall = await host.CallToolAsync(
                "trace_message",
                new Dictionary<string, object?> { ["messageId"] = "no-corr-1" }
            )
            .WaitAsync(Timeout);
        JsonElement missingCorr = McpDiagnostics.AssertSuccess(missingCorrCall);
        Assert.Equal("Resolved", missingCorr.GetProperty("resolution").GetString());
        Assert.Empty(missingCorr.GetProperty("relatedSends").EnumerateArray());
        Assert.Contains(missingCorr.GetProperty("notes").EnumerateArray(), note =>
            note.GetProperty("kind").GetString() == "MissingCorrelationId"
        );
        Assert.Contains(missingCorr.GetProperty("notes").EnumerateArray(), note =>
            note.GetProperty("kind").GetString() == "NoRelatedSends"
        );

        // 4. Truncated/cleared history is explicitly flagged as a gap.
        activityCapture.ClearHistory();
        var expiredCall = await host.CallToolAsync(
                "trace_message",
                new Dictionary<string, object?>
                {
                    ["messageId"] = "parcel-100",
                    ["relatedCursor"] = relatedCursor,
                }
            )
            .WaitAsync(Timeout);
        Assert.True(expiredCall.IsError);
        Assert.Contains(
            "trace_snapshot_expired",
            McpTestProtocol.Text(expiredCall),
            StringComparison.Ordinal
        );
        await plainSender.SendMessageAsync(
            new ServiceBusMessage("after-clear")
            {
                MessageId = "after-clear-1",
                Subject = "AfterClear",
            }
        );
        var gapCall = await host.CallToolAsync(
                "trace_message",
                new Dictionary<string, object?> { ["messageId"] = "after-clear-1" }
            )
            .WaitAsync(Timeout);
        JsonElement withGap = McpDiagnostics.AssertSuccess(gapCall);
        Assert.Equal("Resolved", withGap.GetProperty("resolution").GetString());
        Assert.True(
            long.Parse(
                withGap.GetProperty("missingThrough").GetString()!,
                System.Globalization.CultureInfo.InvariantCulture
            ) > 0
        );
        Assert.True(withGap.GetProperty("truncated").GetBoolean());
        Assert.Contains(withGap.GetProperty("gaps").EnumerateArray(), gap =>
            gap.GetProperty("kind").GetString() == "HistoryEvicted"
        );
        Assert.Contains(withGap.GetProperty("notes").EnumerateArray(), note =>
            note.GetProperty("kind").GetString() == "HistoryIncomplete"
        );

        // 5. Invalid inputs return safe errors.
        var noSelectors = await host.CallToolAsync(
                "trace_message",
                new Dictionary<string, object?>()
            )
            .WaitAsync(Timeout);
        McpDiagnostics.AssertSafeError(noSelectors, secrets);
        var badSeq = await host.CallToolAsync(
                "trace_message",
                new Dictionary<string, object?> { ["sequenceNumber"] = "1" }
            )
            .WaitAsync(Timeout);
        McpDiagnostics.AssertSafeError(badSeq, secrets);
    }

    private static ServiceBusClient CreateClient(int port) =>
        new(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=test;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions
                {
                    MaxRetries = 0,
                    TryTimeout = TimeSpan.FromSeconds(10),
                },
            }
        );

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
