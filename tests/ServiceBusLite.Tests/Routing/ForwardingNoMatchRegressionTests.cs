using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Routing;
using Xunit;

namespace ServiceBusLite.Tests.Routing;

public sealed class ForwardingNoMatchRegressionTests
{
    private static RoutingTopologySnapshot Topology(string? action = null, bool empty = false) =>
        new(
            new Dictionary<string, TopicConfiguration>(StringComparer.OrdinalIgnoreCase)
            {
                ["source"] = new(
                    "source",
                    new(null, null, null),
                    [
                        new(
                            "regional",
                            new(false, null, null, null, null, null, ForwardTo: "depot"),
                            [
                                new(
                                    "dispatched",
                                    new SqlRuleFilter("kind = 'ParcelDispatched'"),
                                    action
                                ),
                            ],
                            CreateDefaultRuleWhenEmpty: false
                        ),
                        new(
                            "direct",
                            new(false, null, null, null, null, null, ForwardTo: null),
                            [
                                new(
                                    "direct-rule",
                                    new SqlRuleFilter("kind = 'ParcelDispatched'"),
                                    null
                                ),
                            ],
                            CreateDefaultRuleWhenEmpty: false
                        ),
                    ]
                ),
                ["depot"] = new(
                    "depot",
                    new(null, null, null),
                    empty
                        ? []
                        :
                        [
                            new(
                                "returns",
                                new(false, null, null, null, null, null, ForwardTo: null),
                                [
                                    new(
                                        "returned",
                                        new SqlRuleFilter("kind = 'ParcelReturned'"),
                                        null
                                    ),
                                ],
                                CreateDefaultRuleWhenEmpty: false
                            ),
                        ]
                ),
            },
            new Dictionary<string, QueueConfiguration>(StringComparer.OrdinalIgnoreCase)
        );

    [Fact]
    public void Rejected_forwarded_example_still_delivers_on_direct_route()
    {
        var result = Preview(Topology());
        var hop = Assert.Single(result.Hops);
        Assert.Equal(RoutingHopStatus.NoMatch, hop.Status);
        Assert.Equal(
            new RoutingNodeRef(RoutingNodeKind.Subscription, "regional", "source"),
            hop.From
        );
        Assert.Contains("synthetic message", hop.Detail);
        Assert.False(Assert.Single(Assert.Single(hop.Subscriptions!).Preview.Rules).Matched);
        Assert.Equal(
            new RoutingFinalDelivery(RoutingNodeKind.Subscription, "direct", "source", 1),
            Assert.Single(result.FinalDeliveries)
        );
    }

    [Fact]
    public void Action_changes_properties_before_downstream_filter()
    {
        var result = Preview(Topology("SET kind = 'ParcelReturned'"));
        Assert.Equal(RoutingHopStatus.Routed, Assert.Single(result.Hops).Status);
        Assert.Contains(result.FinalDeliveries, d => d.Topic == "depot" && d.Name == "returns");
        Assert.Contains(result.FinalDeliveries, d => d.Topic == "source" && d.Name == "direct");
    }

    [Fact]
    public void Empty_topic_has_distinct_explanation()
    {
        var hop = Assert.Single(Preview(Topology(empty: true)).Hops);
        Assert.Equal(RoutingHopStatus.NoMatch, hop.Status);
        Assert.Contains("no subscriptions", hop.Detail);
    }

    private static RecursiveRoutingPreview Preview(RoutingTopologySnapshot topology) =>
        RoutingTopologyPreview.PreviewTopic(
            topology,
            "source",
            new Dictionary<string, object?>(),
            new Dictionary<string, object?> { ["kind"] = "ParcelDispatched" }
        );
}
