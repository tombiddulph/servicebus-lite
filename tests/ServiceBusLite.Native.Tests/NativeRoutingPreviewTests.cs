using System.Net;
using System.Net.Sockets;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class NativeRoutingPreviewTests
{
    private const string QueueXml =
        """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"></QueueDescription>""";

    [Fact]
    public async Task Preview_and_delivery_agree_on_sdk_scalars_and_preserve_opaque_values()
    {
        using var store = new QueueMetadataStore();
        var topic = new TopicConfiguration(
            "prices",
            new TopicProperties(null, null, null),
            [
                new SubscriptionConfiguration(
                    "offers",
                    new(false, null, null, null, null, null, null),
                    [
                        new RuleConfiguration(
                            "match",
                            new SqlRuleFilter(
                                "Price > 10 AND StartTime = SameTime AND EXISTS(Wide) AND Wide IS NOT NULL "
                                    + "AND EXISTS(Blank) AND Blank IS NULL AND NOT EXISTS(Absent)"
                            ),
                            "SET Price = Price * 2; SET Stamp = StartTime"
                        ),
                        new RuleConfiguration(
                            "skip",
                            new SqlRuleFilter(
                                "Price < 10 OR StartTime > SameTime OR Wide = 1 OR Special = 0 OR Tiny = 1"
                            ),
                            null
                        ),
                    ]
                ),
            ]
        );
        Assert.Equal(
            TopicMutationResult.Success,
            store.TryAddTopic(TopicMetadataOptionsMapper.FromConfiguration(topic))
        );
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, null);
        var id = (await reader.ListEntitiesAsync(new(EntityKind.Topic), default)).Items.Single().Id;
        var sub = (await reader.ListEntitiesAsync(new(EntityKind.Subscription, id), default))
            .Items.Single()
            .Id;
        static PropertyValue Raw(string hex) =>
            new("decimal128", Convert.ToBase64String(Convert.FromHexString(hex)));
        var properties = new Dictionary<string, PropertyValue>
        {
            ["Price"] = Raw("303c00000000000000000000000004d2"), // 1234 at scale 2
            ["Unchanged"] = Raw("303c00000000000000000000000004d2"),
            ["StartTime"] = new(
                "com.microsoft:datetime-offset",
                "2026-01-01T12:00:00.0000001+05:00"
            ),
            ["SameTime"] = new(
                "com.microsoft:datetime-offset",
                "2026-01-01T03:00:00.0000001-04:00"
            ),
            ["Blank"] = new("null", null),
            ["Wide"] = Raw("30400001000000000000000000000001"), // coefficient 2^96 + 1
            ["Special"] = Raw("7c000000000000000000000000000000"),
            ["Tiny"] = Raw("2e400000000000000000000000000001"), // scale 256 must not wrap to 0
        };
        var draft = new SendRequest(id, "price"u8.ToArray(), properties);
        var stamp = new PropertyValue(
            "com.microsoft:datetime-offset",
            "2026-01-01T07:00:00.0000001+00:00"
        );
        foreach (bool recursive in new[] { false, true })
        {
            var preview = reader.Preview(
                draft,
                new RoutingPreviewOptions(Recursive: recursive, Explain: true),
                default
            );
            var result = Assert.Single(preview.Subscriptions);
            Assert.Equal(1, result.Copies);
            var match = result.Rules.Single(rule => rule.Name == "match");
            Assert.True(match.Explanation!.Result);
            Assert.Null(result.Rules.Single(rule => rule.Name == "skip").CopyIndex);
            var price = match.Changes.Single(change => change.Name == "Price");
            Assert.Equal(new PropertyValue("decimal", "12.34"), price.Before);
            Assert.Equal(new PropertyValue("decimal", "24.68"), price.After);
            Assert.Equal(stamp, match.Changes.Single(change => change.Name == "Stamp").After);
        }

        await reader.SendAsync(draft, default);
        var row = Assert.Single((await reader.ListMessagesAsync(new(sub), default)).Items);
        var delivered = (await reader.GetMessageAsync(row.Key, default)).ApplicationProperties;
        Assert.Equal(Raw("0c3c00000000000000000000000009a4"), delivered["Price"]);
        Assert.Equal(stamp, delivered["Stamp"]);
        foreach (string key in new[] { "Wide", "Special", "Tiny", "Blank", "Unchanged" })
        {
            Assert.Equal(properties[key], delivered[key]);
        }
    }

    [Fact]
    public async Task Recursive_preview_evaluates_post_action_depot_and_leaves_queues_and_activity_unchanged()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("depot-bristol", QueueXml)));
        Assert.True(store.TryAdd(new QueueMetadata("depot-cardiff", QueueXml)));
        Assert.True(store.TryAdd(new QueueMetadata("east-queue", QueueXml)));

        var regional = new TopicConfiguration("regional", new TopicProperties(null, null, null),
        [
            new SubscriptionConfiguration("bristol",
                new SubscriptionProperties(false, null, null, null, null, null, ForwardTo: "depot-bristol"),
                [new RuleConfiguration("to-bristol", new SqlRuleFilter("depot = 'bristol'"), null),
                    ],
                CreateDefaultRuleWhenEmpty: false),
            new SubscriptionConfiguration("cardiff",
                new SubscriptionProperties(false, null, null, null, null, null, ForwardTo: "depot-cardiff"),
                [new RuleConfiguration("to-cardiff", new SqlRuleFilter("depot = 'cardiff'"), null),
                    ],
                CreateDefaultRuleWhenEmpty: false),
            new SubscriptionConfiguration("audit",
                new SubscriptionProperties(false, null, null, null, null, null, ForwardTo: null),
                []),
            ]);
        var parcels = new TopicConfiguration("parcels", new TopicProperties(null, null, null),
        [
            new SubscriptionConfiguration("westbound",
                new SubscriptionProperties(false, null, null, null, null, null, ForwardTo: "regional"),
                [new RuleConfiguration("route-west", new SqlRuleFilter("region = 'west'"), "SET depot = 'bristol'"),
                    ],
                CreateDefaultRuleWhenEmpty: false),
            new SubscriptionConfiguration("eastbound",
                new SubscriptionProperties(false, null, null, null, null, null, ForwardTo: "east-queue"),
                [new RuleConfiguration("route-east", new SqlRuleFilter("region = 'east'"), null),
                    ],
                CreateDefaultRuleWhenEmpty: false),
            ]);
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(TopicMetadataOptionsMapper.FromConfiguration(regional)));
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(TopicMetadataOptionsMapper.FromConfiguration(parcels)));

        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, null);
        reader.SetCapture(true);

        EntityId parcelsId = (await reader.ListEntitiesAsync(new(EntityKind.Topic, Search: "parcels", ExactName: true), default)).Items.Single().Id;
        EntityId regionalId = (await reader.ListEntitiesAsync(new(EntityKind.Topic, Search: "regional", ExactName: true), default)).Items.Single().Id;
        EntityId bristolQueueId = (await reader.ListEntitiesAsync(new(EntityKind.Queue, Search: "depot-bristol", ExactName: true), default)).Items.Single().Id;
        EntityId cardiffQueueId = (await reader.ListEntitiesAsync(new(EntityKind.Queue, Search: "depot-cardiff", ExactName: true), default)).Items.Single().Id;
        EntityId auditSubId = (await reader.ListEntitiesAsync(new(EntityKind.Subscription, regionalId, Search: "audit", ExactName: true), default)).Items.Single().Id;

        ActivityStatus activityBefore = reader.GetActivityStatus();
        ActivityPage eventsBefore = reader.ReadActivity(new ActivityQuery(activityBefore.BrokerInstanceId, activityBefore.Latest));

        var draft = new SendRequest(
            parcelsId,
            "parcel"u8.ToArray(),
            new Dictionary<string, PropertyValue> { ["region"] = new("string", "west") });

        // Flat preview remains backwards compatible and does not include recursive hops.
        RoutingPreview flat = reader.Preview(draft, default);
        Assert.False(flat.Recursive);
        Assert.Null(flat.Hops);
        Assert.Null(flat.FinalDeliveries);
        Assert.Null(flat.Issues);
        Assert.Contains("current rules", flat.Note, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("consumer", flat.Note, StringComparison.OrdinalIgnoreCase);
        SubscriptionResult flatWest = flat.Subscriptions.Single(s => s.Name == "westbound");
        Assert.Equal("regional", flatWest.ForwardTo);
        Assert.Equal("SET depot = 'bristol'", Assert.Single(flatWest.Rules).Action);

        // Recursive preview follows westbound -> regional -> depot-bristol + regional/audit.
        RoutingPreview recursive = reader.Preview(draft, new RoutingPreviewOptions(Recursive: true, Explain: true), default);
        Assert.True(recursive.Recursive);
        Assert.False(recursive.Truncated);
        Assert.Empty(recursive.Issues!);
        Assert.Equal(2, recursive.Hops!.Count);
        Assert.Equal(RoutingHopOutcome.Routed, recursive.Hops[0].Outcome);
        Assert.Equal("regional", recursive.Hops[0].ToName);
        RuleResult upstreamRule = Assert.Single(
            recursive.Subscriptions.Single(s => s.Name == "westbound").Rules
        );
        Assert.True(upstreamRule.Explanation!.Result);
        RuleResult downstreamRule = Assert.Single(
            recursive.Hops[0].Subscriptions!.Single(s => s.Name == "bristol").Rules
        );
        Assert.True(downstreamRule.Explanation!.Result);
        Assert.Equal(
            "user.depot",
            Assert.Single(downstreamRule.Explanation.Comparisons).LeftProperty
        );
        Assert.Equal(upstreamRule.CopyIndex, recursive.Hops[0].SourceCopyIndex);
        Assert.Equal("route-west", Assert.Single(recursive.Hops[0].ActionOrigins!).Rule);
        Assert.Equal(RoutingHopOutcome.Delivered, recursive.Hops[1].Outcome);
        Assert.Equal("depot-bristol", recursive.Hops[1].ToName);
        Assert.Equal(
            [
                new RoutingDelivery(EntityKind.Queue, "depot-bristol", null, 1),
                new RoutingDelivery(EntityKind.Subscription, "audit", "regional", 1),
            ],
            recursive.FinalDeliveries);

        // Queue depths and activity history are completely unchanged.
        Assert.Equal(0, (await reader.GetCountsAsync(bristolQueueId, default)).Active);
        Assert.Equal(0, (await reader.GetCountsAsync(cardiffQueueId, default)).Active);
        Assert.Equal(0, (await reader.GetCountsAsync(auditSubId, default)).Active);
        ActivityStatus activityAfter = reader.GetActivityStatus();
        ActivityPage eventsAfter = reader.ReadActivity(new ActivityQuery(activityAfter.BrokerInstanceId, activityAfter.Latest));
        Assert.Equal(activityBefore.Latest, activityAfter.Latest);
        Assert.Equal(eventsBefore.Events.Count, eventsAfter.Events.Count);

        // Actual publish delivers the exact same copies predicted by recursive preview.
        await reader.SendAsync(draft with { MessageId = "parcel-1" }, default);
        Assert.Equal(1, (await reader.GetCountsAsync(bristolQueueId, default)).Active);
        Assert.Equal(0, (await reader.GetCountsAsync(cardiffQueueId, default)).Active);
        Assert.Equal(1, (await reader.GetCountsAsync(auditSubId, default)).Active);
        MessageSummary bristolMessage = Assert.Single((await reader.ListMessagesAsync(new(bristolQueueId), default)).Items);
        Assert.Equal("bristol", (await reader.GetMessageAsync(bristolMessage.Key, default)).ApplicationProperties["depot"].Value);
    }

    [Fact]
    public async Task Recursive_preview_reports_live_missing_destination_cycle_and_depth_limit()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("sink", QueueXml)));
        var beta = new TopicConfiguration("beta", new TopicProperties(null, null, null),
        [
            new SubscriptionConfiguration("to-sink",
                new SubscriptionProperties(false, null, null, null, null, null, ForwardTo: "sink"), []),
            ]);
        var alpha = new TopicConfiguration("alpha", new TopicProperties(null, null, null),
        [
            new SubscriptionConfiguration("to-beta",
                new SubscriptionProperties(false, null, null, null, null, null, ForwardTo: "beta"), []),
            ]);
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(TopicMetadataOptionsMapper.FromConfiguration(beta)));
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(TopicMetadataOptionsMapper.FromConfiguration(alpha)));

        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, null);
        EntityId alphaId = (await reader.ListEntitiesAsync(new(EntityKind.Topic, Search: "alpha", ExactName: true), default)).Items.Single().Id;
        var draft = new SendRequest(alphaId, "msg"u8.ToArray());

        // Depth limit exceeded at depth 1 (alpha -> beta is depth 1, beta -> sink is depth 2).
        RoutingPreview limited = reader.Preview(draft, new RoutingPreviewOptions(Recursive: true, MaxDepth: 1), default);
        Assert.True(limited.Truncated);
        Assert.Contains(limited.Issues!, issue => issue.Kind == RoutingPreviewIssueKind.LimitExceeded);
        Assert.Contains(limited.Hops!, hop => hop.Outcome == RoutingHopOutcome.LimitExceeded);

        // Live cycle via runtime queue option override: beta/to-sink -> alpha.
        MessageQueue betaSub = host.Routing.GetTopic("beta").Subscriptions["to-sink"];
        betaSub.UpdateOptions(new QueueOptions { ForwardTo = "alpha" });
        RoutingPreview cyclic = reader.Preview(draft, new RoutingPreviewOptions(Recursive: true), default);
        Assert.Empty(cyclic.FinalDeliveries!);
        RoutingPreviewIssue cycleIssue = Assert.Single(cyclic.Issues!);
        Assert.Equal(RoutingPreviewIssueKind.CycleDetected, cycleIssue.Kind);
        Assert.Contains("alpha -> beta -> alpha", cycleIssue.Message, StringComparison.Ordinal);

        // Live missing destination via runtime queue option override.
        betaSub.UpdateOptions(new QueueOptions { ForwardTo = "vanished-queue" });
        RoutingPreview missing = reader.Preview(draft, new RoutingPreviewOptions(Recursive: true), default);
        Assert.Empty(missing.FinalDeliveries!);
        RoutingPreviewIssue missingIssue = Assert.Single(missing.Issues!);
        Assert.Equal(RoutingPreviewIssueKind.MissingDestination, missingIssue.Kind);
        Assert.Equal("vanished-queue", missingIssue.Target);

        // Out-of-range options are rejected with InvalidRequest.
        var invalid = Assert.Throws<ManagementException>(() =>
            reader.Preview(draft, new RoutingPreviewOptions(Recursive: true, MaxDepth: 0), default));
        Assert.Equal(ManagementError.InvalidRequest, invalid.Error);
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
