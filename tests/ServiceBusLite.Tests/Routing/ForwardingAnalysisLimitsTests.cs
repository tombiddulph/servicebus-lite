using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Routing;
using Xunit;

namespace ServiceBusLite.Tests.Routing;

public sealed class ForwardingAnalysisLimitsTests
{
    [Fact]
    public void Differently_cased_property_names_do_not_prove_a_contradiction()
    {
        var topology = new RoutingTopologySnapshot(
            new Dictionary<string, TopicConfiguration>
            {
                ["source"] = new(
                    "source",
                    new(null, null, null),
                    [
                        new(
                            "forward",
                            new(false, null, null, null, null, null, ForwardTo: "target"),
                            [new("first", new SqlRuleFilter("kind = 'a'"), null)],
                            false
                        ),
                    ]
                ),
                ["target"] = new(
                    "target",
                    new(null, null, null),
                    [
                        new(
                            "sink",
                            new(false, null, null, null, null, null, ForwardTo: null),
                            [new("second", new SqlRuleFilter("Kind = 'b'"), null)],
                            false
                        ),
                    ]
                ),
            },
            new Dictionary<string, QueueConfiguration>()
        );
        var result = ForwardingAnalysis.Analyze(topology, "source");
        Assert.DoesNotContain(result.Findings, finding =>
            finding.Classification == "Contradiction"
        );
        var preview = RoutingTopologyPreview.PreviewTopic(
            topology,
            "source",
            new Dictionary<string, object?>(),
            new Dictionary<string, object?> { ["kind"] = "a", ["Kind"] = "b" }
        );
        Assert.Contains(preview.FinalDeliveries, delivery => delivery.Topic == "target");
    }

    [Fact]
    public void Deep_graph_is_bounded_and_does_not_claim_unvisited_topic_is_empty()
    {
        var topics = new Dictionary<string, TopicConfiguration>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < 20; i++)
        {
            topics["topic" + i] = new(
                "topic" + i,
                new(null, null, null),
                [
                    new(
                        "forward",
                        new(false, null, null, null, null, null, ForwardTo: "topic" + (i + 1)),
                        []
                    ),
                ]
            );
        }
        topics["topic20"] = new("topic20", new(null, null, null), []);
        var topology = new RoutingTopologySnapshot(
            topics,
            new Dictionary<string, QueueConfiguration>()
        );
        var result = ForwardingAnalysis.Analyze(
            topology,
            "topic0",
            new RoutingPreviewLimits(MaxDepth: 4)
        );
        Assert.True(result.Truncated);
        Assert.DoesNotContain(result.Findings, finding => finding.Classification == "EmptyTopic");
    }

    [Fact]
    public void Empty_topic_is_a_static_finding_without_a_matching_example()
    {
        var topology = new RoutingTopologySnapshot(
            new Dictionary<string, TopicConfiguration>
            {
                ["source"] = new(
                    "source",
                    new(null, null, null),
                    [
                        new(
                            "forward",
                            new(false, null, null, null, null, null, ForwardTo: "empty"),
                            [new("filter", new SqlRuleFilter("kind = 'returned'"), null)],
                            false
                        ),
                    ]
                ),
                ["empty"] = new("empty", new(null, null, null), []),
            },
            new Dictionary<string, QueueConfiguration>()
        );
        var finding = Assert.Single(ForwardingAnalysis.Analyze(topology, "source").Findings);
        Assert.Equal("EmptyTopic", finding.Classification);
        Assert.Contains("empty", finding.Path);
    }
}
