using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class RoutingContractComparisonTests
{
    [Fact]
    public void Reverse_comparison_reports_gained_delivery_and_truncation_is_explicit()
    {
        var gained = Compare(Fixture(1, true, "created"), Fixture());
        Assert.Equal(1, Assert.Single(gained.Destinations).Delta);
        Assert.Equal(1, Assert.Single(gained.Subscriptions).Delta);
        var topology = RoutingTopologySnapshot.FromConfiguration(
            ConfigJsonParser.Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"orders",
                  "Subscriptions":[{"Name":"one"},{"Name":"two"}]}]}]}}
                """
            )
        );
        var truncated = RoutingContractComparer.Compare(
            topology,
            "orders",
            Fixture(),
            Fixture(),
            ["priority", "enabled"],
            limits: new RoutingPreviewLimits(
                MaxDepth: 1,
                MaxHops: 1,
                MaxEvaluatedRules: 1,
                MaxCopies: 1
            )
        );
        Assert.True(truncated.BaselineTruncated);
        Assert.True(truncated.CandidateTruncated);
    }

    private static readonly RoutingTopologySnapshot Topology =
        RoutingTopologySnapshot.FromConfiguration(
            ConfigJsonParser.Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{"Name":"sorted"}],
                  "Topics":[{"Name":"orders","Subscriptions":[
                    {"Name":"priority","Properties":{"ForwardTo":"sorted"},"Rules":[
                      {"Name":"match","Properties":{"FilterType":"Sql",
                        "SqlFilter":{"SqlExpression":"priority = 'high' AND enabled = true AND sys.Label = 'created'"}}}
                    ]}
                  ]}]}]}}
                """
            )
        );

    private static RoutingContractFixture Fixture() => Fixture("high", true, "created");

    private static RoutingContractFixture Fixture(
        object? priority,
        object? enabled,
        string? subject
    ) =>
        new(
            subject,
            new Dictionary<string, object?> { ["priority"] = priority, ["enabled"] = enabled }
        );

    private static RoutingContractComparison Compare(
        RoutingContractFixture baseline,
        RoutingContractFixture candidate
    ) =>
        RoutingContractComparer.Compare(
            Topology,
            "orders",
            baseline,
            candidate,
            ["priority", "enabled"]
        );

    [Theory]
    [InlineData("HIGH", true, "created")]
    [InlineData(1, true, "created")]
    [InlineData("high", "true", "created")]
    [InlineData("high", true, "updated")]
    public void Changed_metadata_loses_match_and_forwarded_delivery(
        object priority,
        object enabled,
        string subject
    )
    {
        var result = Compare(Fixture(), Fixture(priority, enabled, subject));
        Assert.True(result.HasDifferences);
        Assert.Equal(-1, Assert.Single(result.Subscriptions).Delta);
        Assert.Equal("match", Assert.Single(result.MatchedRules).Detail);
        Assert.Equal(-1, Assert.Single(result.Destinations).Delta);
        Assert.Equal("sorted", Assert.Single(result.BaselineHops).ToName);
        Assert.Empty(result.CandidateHops);
        Assert.DoesNotContain("created", result.ToJson());
        Assert.DoesNotContain("high", result.ToJson());
    }

    [Fact]
    public void Missing_or_not_allowlisted_property_does_not_match()
    {
        var missing = new RoutingContractFixture(
            "created",
            new Dictionary<string, object?> { ["enabled"] = true }
        );
        Assert.True(Compare(Fixture(), missing).HasDifferences);
        var result = RoutingContractComparer.Compare(
            Topology,
            "orders",
            Fixture(),
            Fixture(),
            ["enabled"]
        );
        Assert.False(result.HasDifferences);
        Assert.Empty(result.Destinations);
    }

    [Fact]
    public void Same_metadata_has_same_routing_regardless_of_body()
    {
        // Bodies are intentionally not part of a routing fixture; any body-only change is irrelevant.
        var result = Compare(Fixture(), Fixture());
        Assert.False(result.HasDifferences);
        Assert.False(result.BaselineTruncated);
        Assert.False(result.CandidateTruncated);
    }
}
