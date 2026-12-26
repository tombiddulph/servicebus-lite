using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using Xunit;

namespace ServiceBusLite.Tests.Configuration;

public sealed class ConfigReloadParsingTests
{
    [Fact]
    public void Updated_configuration_parses_added_entities_and_changed_rules()
    {
        var updated = ConfigJsonParser.Parse("""
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Queues": [{ "Name": "orders" }, { "Name": "added" }],
                  "Topics": [{
                    "Name": "events",
                    "Subscriptions": [{
                      "Name": "west",
                      "Rules": [{
                        "Name": "route",
                        "Properties": {
                          "FilterType": "Sql",
                          "SqlFilter": { "SqlExpression": "region = 'east'" },
                          "Action": { "SqlExpression": "SET version = 'v2'" }
                        }
                      }]
                    }]
                  }]
                }]
              }
            }
            """);

        Assert.Equal(["orders", "added"], updated.Queues.Select(queue => queue.Name));
        var rule = Assert.Single(updated.Topics.Single().Subscriptions.Single().Rules);
        Assert.Equal("route", rule.Name);
        Assert.Equal("region = 'east'", Assert.IsType<SqlRuleFilter>(rule.Filter).Expression);
        Assert.Equal("SET version = 'v2'", rule.ActionExpression);
        var routed = SubscriptionRouter.FromConfiguration(updated.Topics[0].Subscriptions[0]).Route(
            new Dictionary<string, object?>(),
            new Dictionary<string, object?> { ["region"] = "east" });
        Assert.Equal("v2", Assert.Single(routed).ApplicationProperties["version"]);
    }

    [Fact]
    public void Invalid_reload_sql_is_rejected_by_the_parser()
    {
        var exception = Assert.Throws<ConfigurationParseException>(() => ConfigJsonParser.Parse("""
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Topics": [{
                    "Name": "events",
                    "Subscriptions": [{
                      "Name": "west",
                      "Rules": [{
                        "Name": "broken",
                        "Properties": {
                          "FilterType": "Sql",
                          "SqlFilter": { "SqlExpression": "region = = 'west'" }
                        }
                      }]
                    }]
                  }]
                }]
              }
            }
            """));
        Assert.Contains("invalid SQL filter", exception.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Forwarding_validator_detects_a_cycle_across_dynamic_and_configured_nodes()
    {
        var problem = ForwardingValidator.FindProblem(
        [
            new ForwardingNode("dynamic", [new ForwardingLink("configured", "ForwardTo")]),
            new ForwardingNode("configured", [new ForwardingLink("dynamic", "ForwardTo")])
        ]);

        Assert.NotNull(problem);
        Assert.True(problem.IsCycle);
        Assert.Equal("configured", problem.SourceName);
        Assert.Contains("dynamic", problem.Cycle);
        Assert.Contains("configured", problem.Cycle);
    }
}
