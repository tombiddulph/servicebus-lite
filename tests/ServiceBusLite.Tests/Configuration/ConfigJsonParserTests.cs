using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using Xunit;

namespace ServiceBusLite.Tests.Configuration;

public sealed class ConfigJsonParserTests
{
    [Fact]
    public void Applies_sql_options_to_configured_subscription_rules()
    {
        const string json = """
            {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"topic","Subscriptions":[{"Name":"sub","Rules":[{"Name":"rule","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"a = 1 AND b = 2"}}}]}]}]}]}}
            """;

        Assert.Throws<ConfigurationParseException>(() =>
            ConfigJsonParser.Parse(json, new SqlOptions { MaxExpressions = 2 }));
        Assert.Single(ConfigJsonParser.Parse(json).Topics[0].Subscriptions[0].Rules);
    }

    [Fact]
    public void Configured_rule_length_uses_the_supplied_sql_options()
    {
        const string json = """
            {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"topic","Subscriptions":[{"Name":"sub","Rules":[{"Name":"rule","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"priority = 1"}}}]}]}]}]}}
            """;

        Assert.Throws<ConfigurationParseException>(() =>
            ConfigJsonParser.Parse(json, new SqlOptions { MaxLength = 8 }));
    }

    [Fact]
    public void ParsesOfficialConfigShapeAndComments()
    {
        const string json = """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "sbemulatorns",
                  "Queues": [{
                    "Name": "orders",
                    "Properties": {
                      "DeadLetteringOnMessageExpiration": false,
                      "DefaultMessageTimeToLive": "PT1H",
                      "DuplicateDetectionHistoryTimeWindow": "PT20S",
                      "ForwardDeadLetteredMessagesTo": "",
                      "ForwardTo": "",
                      "LockDuration": "PT1M",
                      "MaxDeliveryCount": 3,
                      "RequiresDuplicateDetection": false,
                      "RequiresSession": false
                    }
                  }],
                  "Topics": [{
                    "Name": "events",
                    "Properties": {
                      "DefaultMessageTimeToLive": "PT1H",
                      "DuplicateDetectionHistoryTimeWindow": "PT20S",
                      "RequiresDuplicateDetection": false
                    },
                    "Subscriptions": [{
                      "Name": "all",
                      "Properties": {
                        "DeadLetteringOnMessageExpiration": false,
                        "DefaultMessageTimeToLive": "PT1H",
                        "LockDuration": "PT1M",
                        "MaxDeliveryCount": 3,
                        "ForwardDeadLetteredMessagesTo": "",
                        "ForwardTo": "",
                        "RequiresSession": false
                      },
                      "Rules": [{
                        "Name": "correlation",
                        "Properties": {
                          "FilterType": "Correlation",
                          "CorrelationFilter": {
                            "ContentType": "application/json",
                            "Properties": { "region": "west", "priority": 2 }
                          }
                        }
                      }, {
                        "Name": "sql",
                        "Properties": {
                          "FilterType": "Sql",
                          "SqlFilter": { "SqlExpression": "priority > 1" },
                          "Action": { "SqlExpression": "SET category = 'important'" }
                        }
                      }]
                    }]
                  }]
                }],
                "Logging": { "Type": "Console" }
              }
            }
            // official Config.json samples include comments
            """;

        var result = ConfigJsonParser.Parse(json);

        Assert.Equal("sbemulatorns", result.NamespaceName);
        Assert.Equal("Console", result.Logging!.Type);
        Assert.Equal(TimeSpan.FromMinutes(1), result.Queues[0].Properties.LockDuration);
        Assert.Equal(TimeSpan.FromSeconds(20), result.Queues[0].Properties.DuplicateDetectionHistoryTimeWindow);
        Assert.Equal(TimeSpan.FromHours(1), result.Topics[0].Properties.DefaultMessageTimeToLive);
        var rules = result.Topics[0].Subscriptions[0].Rules;
        Assert.Equal("west", ((CorrelationRuleFilter)rules[0].Filter).Properties["region"].GetString());
        Assert.Equal(2, ((CorrelationRuleFilter)rules[0].Filter).Properties["priority"].GetInt32());
        Assert.Equal("priority > 1", ((SqlRuleFilter)rules[1].Filter).Expression);
        Assert.Equal("SET category = 'important'", rules[1].ActionExpression);
    }

    [Fact]
    public void MissingOptionalPropertiesProduceEmptyEntityLists()
    {
        var result = ConfigJsonParser.Parse("""{"UserConfig":{"Namespaces":[{"Name":"local"}]}}""");

        Assert.Empty(result.Queues);
        Assert.Empty(result.Topics);
    }

    [Fact]
    public void ParsesEnabledDuplicateDetectionForQueuesAndTopics()
    {
        var queued = ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"q","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT20S"}}
            ]}]}}
            """).Queues.Single().Properties;
        Assert.True(queued.RequiresDuplicateDetection);
        Assert.Equal(TimeSpan.FromSeconds(20), queued.DuplicateDetectionHistoryTimeWindow);

        var topic = ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
              {"Name":"t","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT30S"}}
            ]}]}}
            """).Topics.Single().Properties;
        Assert.True(topic.RequiresDuplicateDetection);
        Assert.Equal(TimeSpan.FromSeconds(30), topic.DuplicateDetectionHistoryTimeWindow);
    }

    [Theory]
    [InlineData("\"RequiresSession\":true", "RequiresSession")]
    [InlineData("\"ForwardTo\":\"other\"", "ForwardTo")]
    public void RejectsUnsupportedEnabledQueueFeatures(string property, string errorPath)
    {
        var exception = Assert.Throws<ConfigurationParseException>(() => ConfigJsonParser.Parse(
            """{"UserConfig":{"Namespaces":[{"Name":"local","Queues":[{"Name":"q","Properties":{""" + property + """}}]}]}}"""));

        Assert.Contains(errorPath, exception.Message);
        Assert.Contains("not supported", exception.Message);
    }

    [Theory]
    [InlineData("\"LockDuration\":\"not-a-duration\"", "LockDuration")]
    [InlineData("\"Unexpected\":true", "Unexpected")]
    public void RejectsMalformedOrUnknownProperties(string property, string errorPath)
    {
        var exception = Assert.Throws<ConfigurationParseException>(() => ConfigJsonParser.Parse(
            """{"UserConfig":{"Namespaces":[{"Name":"local","Queues":[{"Name":"q","Properties":{""" + property + """}}]}]}}"""));

        Assert.Contains(errorPath, exception.Message);
    }

    [Theory]
    [InlineData("""{"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{"Name":"q","Properties":{"DefaultMessageTimeToLive":"PT0S"}}]}]}}""", "DefaultMessageTimeToLive")]
    [InlineData("""{"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{"Name":"q","Properties":{"LockDuration":"PT0S"}}]}]}}""", "LockDuration")]
    [InlineData("""{"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"t","Properties":{"DefaultMessageTimeToLive":"PT0S"}}]}]}}""", "DefaultMessageTimeToLive")]
    [InlineData("""{"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{"Name":"q","Properties":{"DuplicateDetectionHistoryTimeWindow":"PT0S"}}]}]}}""", "DuplicateDetectionHistoryTimeWindow")]
    [InlineData("""{"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"t","Properties":{"DuplicateDetectionHistoryTimeWindow":"PT0S"}}]}]}}""", "DuplicateDetectionHistoryTimeWindow")]
    [InlineData("""{"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"t","Subscriptions":[{"Name":"s","Properties":{"DefaultMessageTimeToLive":"PT0S"}}]}]}]}}""", "DefaultMessageTimeToLive")]
    [InlineData("""{"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"t","Subscriptions":[{"Name":"s","Properties":{"LockDuration":"PT0S"}}]}]}]}}""", "LockDuration")]
    public void RejectsZeroTtlAndLockDurations(string json, string durationName)
    {
        var exception = Assert.Throws<ConfigurationParseException>(() => ConfigJsonParser.Parse(json));

        Assert.Contains(durationName, exception.Message);
        Assert.Contains("greater than zero", exception.Message);
    }

    [Fact]
    public void RejectsDuplicateJsonProperties()
    {
        var exception = Assert.Throws<ConfigurationParseException>(() => ConfigJsonParser.Parse(
            """{"UserConfig":{"Namespaces":[{"Name":"first","Name":"second"}]}}"""));

        Assert.Contains("Invalid JSON", exception.Message);
    }

    [Fact]
    public void RejectsCaseInsensitiveDuplicateEntityNames()
    {
        var duplicateQueues = """{"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{"Name":"Orders"},{"Name":"orders"}]}]}}""";
        var duplicateQueueAndTopic = """{"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{"Name":"Orders"}],"Topics":[{"Name":"orders"}]}]}}""";

        foreach (var json in new[] { duplicateQueues, duplicateQueueAndTopic })
        {
            var exception = Assert.Throws<ConfigurationParseException>(() => ConfigJsonParser.Parse(json));
            Assert.Contains("duplicate name", exception.Message);
        }
    }

    [Fact]
    public void RejectsCaseInsensitiveDuplicateSubscriptionAndRuleNames()
    {
        var duplicateSubscriptions = """{"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"t","Subscriptions":[{"Name":"Events"},{"Name":"events"}]}]}]}}""";
        var duplicateRules = """
            {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"t","Subscriptions":[{"Name":"s","Rules":[
              {"Name":"Match","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"a = 1"}}},
              {"Name":"match","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"a = 2"}}}
            ]}]}]}]}}
            """;

        foreach (var json in new[] { duplicateSubscriptions, duplicateRules })
        {
            var exception = Assert.Throws<ConfigurationParseException>(() => ConfigJsonParser.Parse(json));
            Assert.Contains("duplicate name", exception.Message);
        }
    }

    [Fact]
    public void RejectsMultipleNamespaces()
    {
        var exception = Assert.Throws<ConfigurationParseException>(() => ConfigJsonParser.Parse(
            """{"UserConfig":{"Namespaces":[{"Name":"one"},{"Name":"two"}]}}"""));

        Assert.Contains("exactly one namespace", exception.Message);
    }

    [Fact]
    public void RejectsUnsupportedRuleTypesInsteadOfDroppingThem()
    {
        var exception = Assert.Throws<ConfigurationParseException>(() => ConfigJsonParser.Parse(
            """
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"t","Subscriptions":[{"Name":"s","Rules":[{"Name":"r","Properties":{"FilterType":"SqlLike"}}]}]}]}]}}
            """));

        Assert.Contains("FilterType", exception.Message);
        Assert.Contains("supported values are Correlation and Sql", exception.Message);
    }

    [Fact]
    public void RejectsUnsupportedSqlAtItsConfigurationPath()
    {
        var exception = Assert.Throws<ConfigurationParseException>(() => ConfigJsonParser.Parse(
            """{"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"t","Subscriptions":[{"Name":"s","Rules":[{"Name":"r","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"user.Name + 1 = 2"}}}]}]}]}]}}"""));

        Assert.Contains("$.UserConfig.Namespaces[0].Topics[0].Subscriptions[0].Rules[0].Properties.SqlFilter.SqlExpression", exception.Message);
        Assert.Contains("invalid SQL", exception.Message);
    }
}
