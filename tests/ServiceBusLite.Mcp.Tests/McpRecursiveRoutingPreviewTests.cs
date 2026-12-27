using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class McpRecursiveRoutingPreviewTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private const string ParcelsConfigJson = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "mcp-parcels",
              "Queues": [
                { "Name": "depot-bristol" },
                { "Name": "depot-cardiff" },
                { "Name": "east-queue" }
              ],
              "Topics": [
                {
                  "Name": "parcels",
                  "Subscriptions": [
                    {
                      "Name": "westbound",
                      "Properties": { "ForwardTo": "regional" },
                      "Rules": [{
                        "Name": "route-west",
                        "Properties": {
                          "FilterType": "Sql",
                          "SqlFilter": { "SqlExpression": "region = 'west'" },
                          "Action": { "SqlExpression": "SET depot = 'bristol'" }
                        }
                      }]
                    },
                    {
                      "Name": "eastbound",
                      "Properties": { "ForwardTo": "east-queue" },
                      "Rules": [{
                        "Name": "route-east",
                        "Properties": {
                          "FilterType": "Sql",
                          "SqlFilter": { "SqlExpression": "region = 'east'" }
                        }
                      }]
                    }
                  ]
                },
                {
                  "Name": "regional",
                  "Subscriptions": [
                    {
                      "Name": "bristol",
                      "Properties": { "ForwardTo": "depot-bristol" },
                      "Rules": [{
                        "Name": "to-bristol",
                        "Properties": {
                          "FilterType": "Sql",
                          "SqlFilter": { "SqlExpression": "depot = 'bristol'" }
                        }
                      }]
                    },
                    {
                      "Name": "cardiff",
                      "Properties": { "ForwardTo": "depot-cardiff" },
                      "Rules": [{
                        "Name": "to-cardiff",
                        "Properties": {
                          "FilterType": "Sql",
                          "SqlFilter": { "SqlExpression": "depot = 'cardiff'" }
                        }
                      }]
                    }
                  ]
                }
              ]
            }]
          }
        }
        """;

    [Fact]
    public async Task Recursive_preview_routing_evaluates_depot_hops_limits_and_preserves_state()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(ParcelsConfigJson), _ => { });

        using var amqp = new AmqpHost(FreePort(), store);
        amqp.Start();
        var reader = amqp.CreateManagementReader(configFile: true);
        var activityCapture = (IActivityCapture)reader;
        activityCapture.SetCapture(true);
        var activityReader = (IActivityReader)reader;

        var instance = "sbl-rec-" + Guid.NewGuid().ToString("N")[..12];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = reader,
            RoutingPreview = reader as IRoutingPreview,
            ActivityReader = activityReader,
            });
        await using var host = await McpHost.StartAsync(instance);

        ActivityStatus activityBefore = activityReader.GetActivityStatus();

        // 1. Non-recursive call keeps existing flat structure.
        var flatCall = await host.CallToolAsync("preview_routing", new Dictionary<string, object?>
        {
            ["topic"] = "parcels",
            ["properties"] = new Dictionary<string, string> { ["region"] = "west" },
                }).WaitAsync(Timeout);
        JsonElement flat = McpDiagnostics.AssertSuccess(flatCall);
        Assert.False(flat.TryGetProperty("hops", out _));
        Assert.Contains("consumer", flat.GetProperty("note").GetString(), StringComparison.OrdinalIgnoreCase);

        // 2. Recursive call evaluates downstream depot filter after upstream action.
        var recursiveCall = await host.CallToolAsync("preview_routing", new Dictionary<string, object?>
        {
            ["topic"] = "parcels",
            ["properties"] = new Dictionary<string, string> { ["region"] = "west" },
            ["recursive"] = true,
                    ["explain"] = true,
                }).WaitAsync(Timeout);
        Assert.InRange(McpDiagnostics.SerializedLength(recursiveCall), 1, 32 * 1024);
        JsonElement recursive = McpDiagnostics.AssertSuccess(recursiveCall);
        Assert.True(recursive.GetProperty("recursive").GetBoolean());
        Assert.False(recursive.GetProperty("truncated").GetBoolean());
        Assert.Contains("current rules", recursive.GetProperty("note").GetString(), StringComparison.OrdinalIgnoreCase);
        Assert.Contains("consumer", recursive.GetProperty("note").GetString(), StringComparison.OrdinalIgnoreCase);

        JsonElement westbound = McpDiagnostics.ObjectInArray(recursive.GetProperty("subscriptions"), "name", "westbound");
        Assert.Equal("regional", westbound.GetProperty("forwardTo").GetString());
        JsonElement westRule = McpDiagnostics.ObjectInArray(westbound.GetProperty("rules"), "name", "route-west");
        Assert.True(westRule.GetProperty("matched").GetBoolean());
        Assert.True(westRule.GetProperty("explanation").GetProperty("result").GetBoolean());
        Assert.Equal("SET depot = 'bristol'", westRule.GetProperty("action").GetString());

        JsonElement eastbound = McpDiagnostics.ObjectInArray(recursive.GetProperty("subscriptions"), "name", "eastbound");
        JsonElement eastRule = McpDiagnostics.ObjectInArray(eastbound.GetProperty("rules"), "name", "route-east");
        Assert.False(eastRule.GetProperty("matched").GetBoolean());

        JsonElement hops = recursive.GetProperty("hops");
        Assert.Equal(2, hops.GetArrayLength());
        Assert.Equal("regional", hops[0].GetProperty("toName").GetString());
        Assert.Equal(
            "route-west",
            hops[0].GetProperty("actionOrigins")[0].GetProperty("rule").GetString()
        );
        JsonElement downstream = McpDiagnostics.ObjectInArray(
            hops[0].GetProperty("subscriptions"),
            "name",
            "bristol"
        );
        JsonElement downstreamRule = McpDiagnostics.ObjectInArray(
            downstream.GetProperty("rules"),
            "name",
            "to-bristol"
        );
        Assert.True(downstreamRule.GetProperty("explanation").GetProperty("result").GetBoolean());
        Assert.Equal("Routed", hops[0].GetProperty("outcome").GetString());
        Assert.Equal("depot-bristol", hops[1].GetProperty("toName").GetString());
        Assert.Equal("Delivered", hops[1].GetProperty("outcome").GetString());

        JsonElement deliveries = recursive.GetProperty("finalDeliveries");
        Assert.Equal(1, deliveries.GetArrayLength());
        Assert.Equal("Queue", deliveries[0].GetProperty("kind").GetString());
        Assert.Equal("depot-bristol", deliveries[0].GetProperty("name").GetString());
        Assert.Equal(1, deliveries[0].GetProperty("copies").GetInt32());
        Assert.Equal(0, recursive.GetProperty("issues").GetArrayLength());
        Assert.False(recursive.GetProperty("analysisTruncated").GetBoolean());
        JsonElement contradiction = Assert.Single(recursive.GetProperty("analysis").EnumerateArray(),
            finding => finding.GetProperty("classification").GetString() == "Contradiction");
        Assert.Contains("cardiff", contradiction.GetProperty("path").ToString(), StringComparison.OrdinalIgnoreCase);
        Assert.Contains("route-west", contradiction.GetProperty("rules").ToString(), StringComparison.Ordinal);
        Assert.Contains("to-cardiff", contradiction.GetProperty("rules").ToString(), StringComparison.Ordinal);

        // 3. Explicit maxDepth limit triggers LimitExceeded and truncated=true.
        var limitedCall = await host.CallToolAsync("preview_routing", new Dictionary<string, object?>
        {
            ["topic"] = "parcels",
            ["properties"] = new Dictionary<string, string> { ["region"] = "west" },
            ["recursive"] = true,
            ["maxDepth"] = 1,
                }).WaitAsync(Timeout);
        JsonElement limited = McpDiagnostics.AssertSuccess(limitedCall);
        Assert.True(limited.GetProperty("truncated").GetBoolean());
        JsonElement limitIssue = Assert.Single(limited.GetProperty("issues").EnumerateArray());
        Assert.Equal("LimitExceeded", limitIssue.GetProperty("kind").GetString());

        // 4. Invalid arguments are rejected cleanly.
        var badDepthWithoutRecursive = await host.CallToolAsync("preview_routing", new Dictionary<string, object?>
        {
            ["topic"] = "parcels",
            ["maxDepth"] = 2
        }).WaitAsync(Timeout);
        Assert.True(badDepthWithoutRecursive.IsError == true);

        var outOfRangeDepth = await host.CallToolAsync("preview_routing", new Dictionary<string, object?>
        {
            ["topic"] = "parcels",
            ["recursive"] = true,
            ["maxDepth"] = 99,
                }).WaitAsync(Timeout);
        Assert.True(outOfRangeDepth.IsError == true);

        // 5. Queue depths and activity history are completely unchanged.
        var bristolQueue = (await reader.ListEntitiesAsync(new(EntityKind.Queue, Search: "depot-bristol", ExactName: true), default)).Items.Single().Id;
        var cardiffQueue = (await reader.ListEntitiesAsync(new(EntityKind.Queue, Search: "depot-cardiff", ExactName: true), default)).Items.Single().Id;
        Assert.Equal(0, (await reader.GetCountsAsync(bristolQueue, default)).Active);
        Assert.Equal(0, (await reader.GetCountsAsync(cardiffQueue, default)).Active);
        Assert.Equal(activityBefore.Latest, activityReader.GetActivityStatus().Latest);

        // Publish the identical synthetic input and compare actual destinations with the combined preview.
        var topic = (await reader.ListEntitiesAsync(new(EntityKind.Topic, Search: "parcels", ExactName: true), default)).Items.Single().Id;
        await ((IMessageSender)reader).SendAsync(new SendRequest(topic, ReadOnlyMemory<byte>.Empty,
            new Dictionary<string, PropertyValue> { ["region"] = new("string", "west") }), default);
        Assert.Equal(deliveries[0].GetProperty("copies").GetInt32(), (await reader.GetCountsAsync(bristolQueue, default)).Active);
        Assert.Equal(0, (await reader.GetCountsAsync(cardiffQueue, default)).Active);
    }

    [Fact]
    public async Task Recursive_preview_routing_surfaces_missing_destinations_cycles_and_bounds_large_output()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(ParcelsConfigJson), _ => { });
        using var amqp = new AmqpHost(FreePort(), store);
        amqp.Start();
        var reader = amqp.CreateManagementReader(configFile: true);
        var stub = new StubRoutingPreview();

        var instance = "sbl-err-" + Guid.NewGuid().ToString("N")[..12];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = reader,
            RoutingPreview = stub,
            });
        await using var host = await McpHost.StartAsync(instance);

        stub.Response = new RoutingPreview(
            DateTimeOffset.UtcNow,
            [new SubscriptionResult("westbound", 1,
                [new RuleResult("route-west", false, 0, [], Action: "SET depot = 'missing'")],
                ForwardTo: "missing-depot"),
            ],
            Recursive: true,
            Hops:
            [
                new RoutingHop(1, new RoutingEntityRef(EntityKind.Subscription, "westbound", "parcels"),
                    0, "missing-depot", null, RoutingHopOutcome.MissingDestination,
                    Detail: "Forwarding destination 'missing-depot' was not found."),
            ],
            FinalDeliveries: [],
            Issues:
            [
                new RoutingPreviewIssue(RoutingPreviewIssueKind.MissingDestination,
                    new RoutingEntityRef(EntityKind.Subscription, "westbound", "parcels"),
                    "missing-depot",
                    "Forwarding destination 'missing-depot' was not found."),
            ],
            Truncated: false,
            Note: RoutingPreview.DefaultNote);

        var missingCall = await host.CallToolAsync("preview_routing", new Dictionary<string, object?>
        {
            ["topic"] = "parcels",
            ["recursive"] = true
        }).WaitAsync(Timeout);
        JsonElement missing = McpDiagnostics.AssertSuccess(missingCall);
        Assert.Equal("MissingDestination",
            Assert.Single(missing.GetProperty("issues").EnumerateArray()).GetProperty("kind").GetString());

        stub.Response = new RoutingPreview(
            DateTimeOffset.UtcNow,
            [new SubscriptionResult("westbound", 1,
                [new RuleResult("route-west", false, 0, [])],
                ForwardTo: "regional"),
            ],
            Recursive: true,
            Hops:
            [
                new RoutingHop(1, new RoutingEntityRef(EntityKind.Subscription, "westbound", "parcels"),
                    0, "regional", EntityKind.Topic, RoutingHopOutcome.Routed),
                new RoutingHop(2, new RoutingEntityRef(EntityKind.Subscription, "bristol", "regional"),
                    0, "parcels", EntityKind.Topic, RoutingHopOutcome.CycleDetected,
                    Detail: "Forwarding cycle detected: parcels -> regional -> parcels."),
            ],
            FinalDeliveries: [],
            Issues:
            [
                new RoutingPreviewIssue(RoutingPreviewIssueKind.CycleDetected,
                    new RoutingEntityRef(EntityKind.Subscription, "bristol", "regional"),
                    "parcels",
                    "Forwarding cycle detected: parcels -> regional -> parcels."),
            ],
            Truncated: false,
            Note: RoutingPreview.DefaultNote);

        var cycleCall = await host.CallToolAsync("preview_routing", new Dictionary<string, object?>
        {
            ["topic"] = "parcels",
            ["recursive"] = true
        }).WaitAsync(Timeout);
        JsonElement cycle = McpDiagnostics.AssertSuccess(cycleCall);
        JsonElement cycleIssue = Assert.Single(cycle.GetProperty("issues").EnumerateArray());
        Assert.Equal("CycleDetected", cycleIssue.GetProperty("kind").GetString());
        Assert.Contains("parcels -> regional -> parcels", cycleIssue.GetProperty("message").GetString(),
            StringComparison.Ordinal);

        // Large recursive payload is trimmed cleanly to stay within the 32 KiB MCP response bound.
        var manyHops = Enumerable.Range(1, 64)
            .Select(i => new RoutingHop(
                1,
                new RoutingEntityRef(EntityKind.Subscription, $"sub-{i}", "parcels"),
                0,
                $"dest-{i}-{new string('x', 200)}",
                EntityKind.Queue,
                RoutingHopOutcome.Delivered,
                Detail: new string('d', 400)))
            .ToArray();
        stub.Response = new RoutingPreview(
            DateTimeOffset.UtcNow,
            [new SubscriptionResult("westbound", 1, [new RuleResult("r", false, 0, [],
                Explanation: new FilterExplanation(true, [], false, new string('e', 4096), []))])],
            Recursive: true,
            Hops: manyHops,
            FinalDeliveries: [new RoutingDelivery(EntityKind.Queue, "depot-bristol", null, 64)],
            Issues: [],
            Truncated: false,
            Note: RoutingPreview.DefaultNote,
            Analysis: [.. Enumerable.Range(0, 64).Select(i => new ForwardingAnalysisFinding(
                "Unknown", [$"path-{i}"], ["rule"], new string('a', 1000)))]);

        var boundedCall = await host.CallToolAsync("preview_routing", new Dictionary<string, object?>
        {
            ["topic"] = "parcels",
            ["recursive"] = true,
            ["explain"] = true
        }).WaitAsync(Timeout);
        Assert.InRange(McpDiagnostics.SerializedLength(boundedCall), 1, 32 * 1024);
        JsonElement bounded = McpDiagnostics.AssertSuccess(boundedCall);
        Assert.True(bounded.GetProperty("truncated").GetBoolean());
        Assert.True(bounded.GetProperty("hopsTruncated").GetBoolean());
        Assert.True(bounded.GetProperty("analysisTruncated").GetBoolean());
        Assert.True(bounded.GetProperty("subscriptionsTruncated").GetBoolean() ||
            bounded.GetProperty("subscriptions").EnumerateArray().Any(s => s.GetProperty("rulesTruncated").GetBoolean()));
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class StubRoutingPreview : IRoutingPreview
    {
        public RoutingPreview? Response { get; set; }

        public RoutingPreview Preview(SendRequest request, CancellationToken cancellationToken) =>
            Response ?? new RoutingPreview(DateTimeOffset.UtcNow, [], Note: RoutingPreview.DefaultNote);

        public RoutingPreview Preview(SendRequest request, RoutingPreviewOptions options,
            CancellationToken cancellationToken) =>
            Response ?? new RoutingPreview(DateTimeOffset.UtcNow, [], Recursive: options.Recursive,
                Note: RoutingPreview.DefaultNote);
    }
}
