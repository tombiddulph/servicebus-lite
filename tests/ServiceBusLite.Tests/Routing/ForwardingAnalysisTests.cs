using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Routing;
using Xunit;

namespace ServiceBusLite.Tests.Routing;

public sealed class ForwardingAnalysisTests
{
    private static RoutingTopologySnapshot Topology(
        string sourceFilter,
        string downstreamFilter,
        string? action = null
    ) =>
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
                            [new("upstream", new SqlRuleFilter(sourceFilter), action)],
                            false
                        ),
                        new(
                            "direct",
                            new(false, null, null, null, null, null, ForwardTo: null),
                            [new("direct", new SqlRuleFilter(sourceFilter), null)],
                            false
                        ),
                    ]
                ),
                ["depot"] = new(
                    "depot",
                    new(null, null, null),
                    [
                        new(
                            "returned",
                            new(false, null, null, null, null, null, ForwardTo: null),
                            [new("downstream", new SqlRuleFilter(downstreamFilter), null)],
                            false
                        ),
                    ]
                ),
            },
            new Dictionary<string, QueueConfiguration>(StringComparer.OrdinalIgnoreCase)
        );

    [Fact]
    public void Proves_disjoint_equality_and_in_for_a_specific_rule_path()
    {
        var result = ForwardingAnalysis.Analyze(
            Topology("kind IN ('dispatched', 'created')", "kind = 'returned'"),
            "source"
        );
        var finding = Assert.Single(result.Findings);
        Assert.Equal("Contradiction", finding.Classification);
        Assert.Contains("source/regional", finding.Path);
        Assert.Contains("depot/returned", finding.Path);
        Assert.Equal(2, finding.Rules.Count);
        Assert.False(result.Truncated);
    }

    [Fact]
    public void Set_action_replaces_constraint_before_next_hop()
    {
        var result = ForwardingAnalysis.Analyze(
            Topology(
                "kind = 'dispatched'",
                "kind IN ('returned', 'other')",
                "SET kind = 'returned'"
            ),
            "source"
        );
        Assert.Empty(result.Findings);
    }

    [Fact]
    public void Unsupported_filter_and_action_never_produce_a_proof()
    {
        var filter = ForwardingAnalysis.Analyze(
            Topology("kind LIKE 'd%'", "kind = 'returned'"),
            "source"
        );
        Assert.Contains(filter.Findings, f => f.Classification == "Unknown");
        Assert.DoesNotContain(filter.Findings, f => f.Classification == "Contradiction");
        var action = ForwardingAnalysis.Analyze(
            Topology("kind = 'dispatched'", "kind = 'returned'", "SET kind = other"),
            "source"
        );
        Assert.Contains(action.Findings, f => f.Classification == "Unknown");
        Assert.DoesNotContain(action.Findings, f => f.Classification == "Contradiction");
    }

    [Fact]
    public void Analysis_reports_limit_instead_of_claiming_complete_coverage()
    {
        var result = ForwardingAnalysis.Analyze(
            Topology("kind = 'dispatched'", "kind = 'returned'"),
            "source",
            new RoutingPreviewLimits(MaxEvaluatedRules: 1)
        );
        Assert.True(result.Truncated);
    }
}
