using System.Text.Json;
using Azure.Messaging.ServiceBus;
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
        Assert.False(truncated.IsComplete);
        Assert.False(truncated.HasObservedDifferences);
        Assert.True(truncated.HasDifferences);
        Assert.False(truncated.IsMatch);
        using var json = JsonDocument.Parse(truncated.ToJson());
        Assert.False(json.RootElement.GetProperty("isComplete").GetBoolean());
        Assert.False(json.RootElement.GetProperty("isMatch").GetBoolean());
        Assert.True(json.RootElement.GetProperty("hasDifferences").GetBoolean());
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
    public void Different_sdk_message_bodies_with_same_metadata_have_same_routing()
    {
        var before = new ServiceBusMessage("""{"order":1,"amount":42}""") { Subject = "created" };
        var after = new ServiceBusMessage("""{"order":"changed","newField":true}""")
        {
            Subject = "created",
        };
        before.ApplicationProperties["priority"] = "high";
        before.ApplicationProperties["enabled"] = true;
        after.ApplicationProperties["priority"] = "high";
        after.ApplicationProperties["enabled"] = true;
        Assert.NotEqual(before.Body.ToString(), after.Body.ToString());

        static RoutingContractFixture Map(ServiceBusMessage message) =>
            new(
                message.Subject,
                message.ApplicationProperties.ToDictionary(
                    item => item.Key,
                    item => (object?)item.Value
                )
            );

        var result = Compare(Map(before), Map(after));
        Assert.True(result.IsMatch);
        Assert.True(result.IsComplete);
        Assert.False(result.HasDifferences);
        Assert.False(result.BaselineTruncated);
        Assert.False(result.CandidateTruncated);
    }

    [Fact]
    public void Forwarded_topic_evaluates_rule_actions_and_reports_downstream_changes()
    {
        var topology = RoutingTopologySnapshot.FromConfiguration(
            ConfigJsonParser.Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{"Name":"depot"}],"Topics":[
                  {"Name":"orders","Subscriptions":[{"Name":"intake","Properties":{"ForwardTo":"regional"},
                    "Rules":[{"Name":"tag","Properties":{"FilterType":"Sql",
                      "SqlFilter":{"SqlExpression":"priority = 'high'"},
                      "Action":{"SqlExpression":"SET region = 'west'"}}}]}]},
                  {"Name":"regional","Subscriptions":[{"Name":"west","Properties":{"ForwardTo":"depot"},
                    "Rules":[{"Name":"select-west","Properties":{"FilterType":"Sql",
                      "SqlFilter":{"SqlExpression":"region = 'west'"}}}]}]}
                ]}]}}
                """
            )
        );
        var result = RoutingContractComparer.Compare(
            topology,
            "orders",
            Fixture(),
            Fixture(1, true, "created"),
            ["priority"]
        );
        Assert.True(result.IsComplete);
        Assert.Equal(2, result.Subscriptions.Count);
        Assert.Contains(result.MatchedRules, item =>
            item.Topic == "orders" && item.Detail == "tag" && item.Delta == -1
        );
        Assert.Contains(result.MatchedRules, item =>
            item.Topic == "regional" && item.Detail == "select-west" && item.Delta == -1
        );
        Assert.Equal(-1, Assert.Single(result.Destinations).Delta);
        Assert.Equal(["regional", "depot"], result.BaselineHops.Select(hop => hop.ToName));
        Assert.Empty(result.CandidateHops);
        using var json = JsonDocument.Parse(result.ToJson(indented: true));
        Assert.Equal(
            "regional",
            json.RootElement.GetProperty("baselineHops")[0].GetProperty("toName").GetString()
        );
        Assert.DoesNotContain("SET region", result.ToJson());
    }

    [Fact]
    public void One_sided_truncation_is_incomplete()
    {
        var topology = RoutingTopologySnapshot.FromConfiguration(
            ConfigJsonParser.Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"orders",
                  "Subscriptions":[
                    {"Name":"first","Rules":[{"Name":"filter","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"priority = 'high'"}}}]},
                    {"Name":"second","Rules":[{"Name":"filter","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"priority = 'high'"}}}]}
                  ]}]}]}}
                """
            )
        );
        var result = RoutingContractComparer.Compare(
            topology,
            "orders",
            Fixture(1, true, "created"),
            Fixture(),
            ["priority"],
            limits: new RoutingPreviewLimits(MaxCopies: 1)
        );
        Assert.False(result.BaselineTruncated);
        Assert.True(result.CandidateTruncated);
        Assert.False(result.IsComplete);
        Assert.False(result.IsMatch);
        Assert.True(result.HasDifferences);
    }
}
