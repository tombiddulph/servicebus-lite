using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Routing;
using Xunit;

namespace ServiceBusLite.Tests.Routing;

public sealed class RoutingTopologyPreviewTests
{
    private static readonly BrokerConfiguration ParcelsConfiguration = ConfigJsonParser.Parse("""
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "ns",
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
        """);

    [Fact]
    public void Parcels_westbound_action_sets_depot_and_downstream_regional_filter_routes_to_depot_queue()
    {
        var topology = RoutingTopologySnapshot.FromConfiguration(ParcelsConfiguration);
        var application = new Dictionary<string, object?> { ["region"] = "west" };

        RecursiveRoutingPreview preview = RoutingTopologyPreview.PreviewTopic(
            topology,
            "parcels",
            new Dictionary<string, object?>(),
            application);

        Assert.False(preview.Truncated);
        Assert.Empty(preview.Issues);
        Assert.Equal(2, preview.Subscriptions.Count);

        RoutingSubscriptionNode westbound = preview.Subscriptions.Single(item => item.Preview.SubscriptionName == "westbound");
        Assert.Equal("regional", westbound.ForwardTo);
        Assert.Equal(1, westbound.Preview.CopyCount);
        RulePreview westRule = Assert.Single(westbound.Preview.Rules);
        Assert.True(westRule.Matched);
        Assert.Equal("SET depot = 'bristol'", westRule.ActionExpression);
        Assert.Equal(new ApplicationPropertyChange("depot", false, null, "bristol"), Assert.Single(westRule.Changes));

        RoutingSubscriptionNode eastbound = preview.Subscriptions.Single(item => item.Preview.SubscriptionName == "eastbound");
        Assert.Equal("east-queue", eastbound.ForwardTo);
        Assert.Equal(0, eastbound.Preview.CopyCount);
        Assert.False(Assert.Single(eastbound.Preview.Rules).Matched);

        Assert.Equal(2, preview.Hops.Count);
        RoutingHopPreview regionalHop = preview.Hops[0];
        Assert.Equal(1, regionalHop.Depth);
        Assert.Equal(new RoutingNodeRef(RoutingNodeKind.Subscription, "westbound", "parcels"), regionalHop.From);
        Assert.Equal(0, regionalHop.SourceCopyIndex);
        Assert.Equal("regional", regionalHop.ToName);
        Assert.Equal(RoutingNodeKind.Topic, regionalHop.ToKind);
        Assert.Equal(RoutingHopStatus.Routed, regionalHop.Status);
        Assert.NotNull(regionalHop.Subscriptions);
        Assert.Equal(2, regionalHop.Subscriptions.Count);
        Assert.True(Assert.Single(regionalHop.Subscriptions.Single(s => s.Preview.SubscriptionName == "bristol").Preview.Rules).Matched);
        Assert.False(Assert.Single(regionalHop.Subscriptions.Single(s => s.Preview.SubscriptionName == "cardiff").Preview.Rules).Matched);

        RoutingHopPreview depotHop = preview.Hops[1];
        Assert.Equal(2, depotHop.Depth);
        Assert.Equal(new RoutingNodeRef(RoutingNodeKind.Subscription, "bristol", "regional"), depotHop.From);
        Assert.Equal("depot-bristol", depotHop.ToName);
        Assert.Equal(RoutingNodeKind.Queue, depotHop.ToKind);
        Assert.Equal(RoutingHopStatus.Delivered, depotHop.Status);

        RoutingFinalDelivery finalDelivery = Assert.Single(preview.FinalDeliveries);
        Assert.Equal(new RoutingFinalDelivery(RoutingNodeKind.Queue, "depot-bristol", null, 1), finalDelivery);

        // Original properties dictionary is untouched.
        Assert.False(application.ContainsKey("depot"));
    }

    [Fact]
    public void Downstream_filters_evaluate_post_action_system_properties_and_property_removals()
    {
        var topology = new RoutingTopologySnapshot(
            new Dictionary<string, TopicConfiguration>(StringComparer.OrdinalIgnoreCase)
            {
                ["intake"] = new("intake", new(null, null, null),
                [
                    new("enrich",
                        new(false, null, null, null, null, null, ForwardTo: "dispatch"),
                        [new("tag-vip", new SqlRuleFilter("1=1"), "SET sys.Label = 'vip'; REMOVE temporary")],
                        CreateDefaultRuleWhenEmpty: false)
                ]),
                ["dispatch"] = new("dispatch", new(null, null, null),
                [
                    new("vip-clean",
                        new(false, null, null, null, null, null, ForwardTo: "vip-queue"),
                        [new("match-vip", new SqlRuleFilter("sys.Label = 'vip' AND NOT EXISTS(temporary)"), null)],
                        CreateDefaultRuleWhenEmpty: false),
                    new("vip-correlation",
                        new(false, null, null, null, null, null, ForwardTo: null),
                        [new("corr", new CorrelationRuleFilter(null, null, "vip", null, null, null, null, null,
                            new Dictionary<string, System.Text.Json.JsonElement>()), null)],
                        CreateDefaultRuleWhenEmpty: false)
                ])
            },
            new Dictionary<string, QueueConfiguration>(StringComparer.OrdinalIgnoreCase)
            {
                ["vip-queue"] = new("vip-queue", new(false, null, null, null, null, null, null, null, null))
            });

        RecursiveRoutingPreview preview = RoutingTopologyPreview.PreviewTopic(
            topology,
            "intake",
            new Dictionary<string, object?> { ["Subject"] = "normal", ["Label"] = "normal" },
            new Dictionary<string, object?> { ["temporary"] = "drop-me" });

        Assert.False(preview.Truncated);
        Assert.Empty(preview.Issues);
        Assert.Equal(
            [
                new RoutingFinalDelivery(RoutingNodeKind.Queue, "vip-queue", null, 1),
                new RoutingFinalDelivery(RoutingNodeKind.Subscription, "vip-correlation", "dispatch", 1)
            ],
            preview.FinalDeliveries);
    }

    [Fact]
    public void Multiple_action_copies_queue_chains_and_diamond_fan_in_accumulate_final_copy_counts()
    {
        var topology = new RoutingTopologySnapshot(
            new Dictionary<string, TopicConfiguration>(StringComparer.OrdinalIgnoreCase)
            {
                ["source"] = new("source", new(null, null, null),
                [
                    new("branch-a",
                        new(false, null, null, null, null, null, ForwardTo: "relay-queue"),
                        [
                            new("r1", new SqlRuleFilter("1=1"), "SET lane = 'a1'"),
                            new("r2", new SqlRuleFilter("1=1"), "SET lane = 'a2'")
                        ],
                        CreateDefaultRuleWhenEmpty: false),
                    new("branch-b",
                        new(false, null, null, null, null, null, ForwardTo: "shared-topic"),
                        [],
                        CreateDefaultRuleWhenEmpty: true)
                ]),
                ["shared-topic"] = new("shared-topic", new(null, null, null),
                [
                    new("sink-sub",
                        new(false, null, null, null, null, null, ForwardTo: "final-queue"),
                        [],
                        CreateDefaultRuleWhenEmpty: true)
                ])
            },
            new Dictionary<string, QueueConfiguration>(StringComparer.OrdinalIgnoreCase)
            {
                ["relay-queue"] = new("relay-queue", new(false, null, null, null, null, null, null, null, "shared-topic")),
                ["final-queue"] = new("final-queue", new(false, null, null, null, null, null, null, null, null))
            });

        RecursiveRoutingPreview preview = RoutingTopologyPreview.PreviewTopic(
            topology,
            "source",
            new Dictionary<string, object?>(),
            new Dictionary<string, object?>());

        Assert.False(preview.Truncated);
        Assert.Empty(preview.Issues);
        // branch-a produces 2 copies -> relay-queue -> shared-topic -> final-queue (2)
        // branch-b produces 1 copy -> shared-topic -> final-queue (1)
        // Total = 3 copies in final-queue with no false cycle detection!
        RoutingFinalDelivery delivery = Assert.Single(preview.FinalDeliveries);
        Assert.Equal(new RoutingFinalDelivery(RoutingNodeKind.Queue, "final-queue", null, 3), delivery);
        Assert.Contains(preview.Hops, hop => hop.ToName == "relay-queue" && hop.Status == RoutingHopStatus.Forwarded);
    }

    [Fact]
    public void Missing_forwarding_destination_is_reported_explicitly()
    {
        var topology = new RoutingTopologySnapshot(
            new Dictionary<string, TopicConfiguration>(StringComparer.OrdinalIgnoreCase)
            {
                ["parcels"] = new("parcels", new(null, null, null),
                [
                    new("lost",
                        new(false, null, null, null, null, null, ForwardTo: "missing-depot"),
                        [],
                        CreateDefaultRuleWhenEmpty: true)
                ])
            },
            new Dictionary<string, QueueConfiguration>(StringComparer.OrdinalIgnoreCase));

        RecursiveRoutingPreview preview = RoutingTopologyPreview.PreviewTopic(
            topology,
            "parcels",
            new Dictionary<string, object?>(),
            new Dictionary<string, object?>());

        Assert.False(preview.Truncated);
        Assert.Empty(preview.FinalDeliveries);
        RoutingHopPreview hop = Assert.Single(preview.Hops);
        Assert.Equal(RoutingHopStatus.MissingDestination, hop.Status);
        Assert.Equal("missing-depot", hop.ToName);
        Assert.Null(hop.ToKind);

        RoutingIssue issue = Assert.Single(preview.Issues);
        Assert.Equal(RoutingIssueKind.MissingDestination, issue.Kind);
        Assert.Equal("missing-depot", issue.Target);
        Assert.Contains("missing-depot", issue.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Topic_and_queue_forwarding_cycles_are_detected_and_reported_explicitly()
    {
        var topicCycle = new RoutingTopologySnapshot(
            new Dictionary<string, TopicConfiguration>(StringComparer.OrdinalIgnoreCase)
            {
                ["alpha"] = new("alpha", new(null, null, null),
                [
                    new("to-beta", new(false, null, null, null, null, null, ForwardTo: "beta"), [])
                ]),
                ["beta"] = new("beta", new(null, null, null),
                [
                    new("to-alpha", new(false, null, null, null, null, null, ForwardTo: "alpha"), [])
                ])
            },
            new Dictionary<string, QueueConfiguration>(StringComparer.OrdinalIgnoreCase));

        RecursiveRoutingPreview topicResult = RoutingTopologyPreview.PreviewTopic(
            topicCycle, "alpha", new Dictionary<string, object?>(), new Dictionary<string, object?>());

        Assert.Empty(topicResult.FinalDeliveries);
        RoutingIssue topicIssue = Assert.Single(topicResult.Issues);
        Assert.Equal(RoutingIssueKind.CycleDetected, topicIssue.Kind);
        Assert.Equal("alpha", topicIssue.Target);
        Assert.Contains("alpha -> beta -> alpha", topicIssue.Message, StringComparison.Ordinal);
        Assert.Contains(topicResult.Hops, hop => hop.Status == RoutingHopStatus.CycleDetected && hop.ToName == "alpha");

        var queueCycle = new RoutingTopologySnapshot(
            new Dictionary<string, TopicConfiguration>(StringComparer.OrdinalIgnoreCase)
            {
                ["start"] = new("start", new(null, null, null),
                [
                    new("to-q1", new(false, null, null, null, null, null, ForwardTo: "q1"), [])
                ])
            },
            new Dictionary<string, QueueConfiguration>(StringComparer.OrdinalIgnoreCase)
            {
                ["q1"] = new("q1", new(false, null, null, null, null, null, null, null, "q2")),
                ["q2"] = new("q2", new(false, null, null, null, null, null, null, null, "q1"))
            });

        RecursiveRoutingPreview queueResult = RoutingTopologyPreview.PreviewTopic(
            queueCycle, "start", new Dictionary<string, object?>(), new Dictionary<string, object?>());

        Assert.Empty(queueResult.FinalDeliveries);
        RoutingIssue queueIssue = Assert.Single(queueResult.Issues);
        Assert.Equal(RoutingIssueKind.CycleDetected, queueIssue.Kind);
        Assert.Equal("q1", queueIssue.Target);
        Assert.Contains("q1 -> q2 -> q1", queueIssue.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Exceeded_depth_hops_rules_and_copy_limits_are_reported_explicitly()
    {
        var topology = RoutingTopologySnapshot.FromConfiguration(ParcelsConfiguration);
        var application = new Dictionary<string, object?> { ["region"] = "west" };

        // Depth limit (parcels -> regional is depth 1, regional -> depot-bristol is depth 2).
        RecursiveRoutingPreview depthLimited = RoutingTopologyPreview.PreviewTopic(
            topology, "parcels", new Dictionary<string, object?>(), application,
            limits: new RoutingPreviewLimits(MaxDepth: 1));
        Assert.True(depthLimited.Truncated);
        Assert.Empty(depthLimited.FinalDeliveries);
        Assert.Contains(depthLimited.Issues, issue => issue.Kind == RoutingIssueKind.LimitExceeded &&
            issue.Message.Contains("depth", StringComparison.OrdinalIgnoreCase));
        Assert.Contains(depthLimited.Hops, hop => hop.Status == RoutingHopStatus.LimitExceeded);

        // Hop limit.
        RecursiveRoutingPreview hopLimited = RoutingTopologyPreview.PreviewTopic(
            topology, "parcels", new Dictionary<string, object?>(), application,
            limits: new RoutingPreviewLimits(MaxHops: 1));
        Assert.True(hopLimited.Truncated);
        Assert.Contains(hopLimited.Issues, issue => issue.Kind == RoutingIssueKind.LimitExceeded &&
            issue.Message.Contains("hops", StringComparison.OrdinalIgnoreCase));

        // Evaluated rule limit.
        RecursiveRoutingPreview ruleLimited = RoutingTopologyPreview.PreviewTopic(
            topology, "parcels", new Dictionary<string, object?>(), application,
            limits: new RoutingPreviewLimits(MaxEvaluatedRules: 2));
        Assert.True(ruleLimited.Truncated);
        Assert.Contains(ruleLimited.Issues, issue => issue.Kind == RoutingIssueKind.LimitExceeded &&
            issue.Message.Contains("rules", StringComparison.OrdinalIgnoreCase));

        // Copy limit.
        var fanoutTopology = new RoutingTopologySnapshot(
            new Dictionary<string, TopicConfiguration>(StringComparer.OrdinalIgnoreCase)
            {
                ["fanout"] = new("fanout", new(null, null, null),
                [
                    new("s1", new(false, null, null, null, null, null, ForwardTo: "q1"), []),
                    new("s2", new(false, null, null, null, null, null, ForwardTo: "q2"), [])
                ])
            },
            new Dictionary<string, QueueConfiguration>(StringComparer.OrdinalIgnoreCase)
            {
                ["q1"] = new("q1", new(false, null, null, null, null, null, null, null, null)),
                ["q2"] = new("q2", new(false, null, null, null, null, null, null, null, null))
            });
        RecursiveRoutingPreview copyLimited = RoutingTopologyPreview.PreviewTopic(
            fanoutTopology, "fanout", new Dictionary<string, object?>(), new Dictionary<string, object?>(),
            limits: new RoutingPreviewLimits(MaxCopies: 1));
        Assert.True(copyLimited.Truncated);
        Assert.Single(copyLimited.FinalDeliveries);
        Assert.Contains(copyLimited.Issues, issue => issue.Kind == RoutingIssueKind.LimitExceeded &&
            issue.Message.Contains("copies", StringComparison.OrdinalIgnoreCase));
    }
}
