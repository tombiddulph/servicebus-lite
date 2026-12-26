using System.Xml.Linq;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ConfigurationReloadStoreTests
{
    private const string SimpleTopicConfig = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "local",
              "Topics": [{
                "Name": "events",
                "Subscriptions": [{
                  "Name": "all",
                  "Rules": [{
                    "Name": "route",
                    "Properties": {
                      "FilterType": "Sql",
                      "SqlFilter": { "SqlExpression": "region = 'west'" },
                      "Action": { "SqlExpression": "SET version = 'v1'" }
                    }
                  }]
                }]
              }]
            }]
          }
        }
        """;

    [Fact]
    public void ApplyConfiguration_rejects_a_combined_forwarding_cycle_before_mutating()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[{"Name":"configured"}]}]}}
            """), Assert.Fail);
        Assert.True(store.TryAdd(new QueueMetadata("dynamic", QueueXml("configured"))));

        var invalid = new BrokerConfiguration("local",
            [
                new QueueConfiguration("configured", new QueueProperties(
                    null, null, null, null, null, null, null, null, "dynamic")),
                new QueueConfiguration("new-queue", new QueueProperties(
                    null, null, null, null, null, null, null, null, null))
            ],
            [], null);

        var exception = Assert.Throws<ArgumentException>(() => store.ApplyConfiguration(invalid));
        Assert.Contains("cycle", exception.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Null(store.Get("new-queue"));
        Assert.DoesNotContain("dynamic", store.Get("configured")!.DescriptionXml, StringComparison.Ordinal);
        Assert.NotNull(store.Get("dynamic"));
    }

    [Fact]
    public void ApplyConfiguration_retains_a_forwarding_target_and_removes_an_empty_entity()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[{"Name":"empty-queue"},{"Name":"target"}]}]}}
            """), Assert.Fail);
        Assert.True(store.TryAdd(new QueueMetadata("forwarder", QueueXml("target"))));

        var result = store.ApplyConfiguration(new BrokerConfiguration("local", [], [], null));

        Assert.True(result.Applied);
        Assert.Null(store.Get("empty-queue"));
        Assert.NotNull(store.Get("target"));
        Assert.NotNull(store.Get("forwarder"));
        Assert.Contains("queue empty-queue", result.Removed);
        Assert.Contains("queue target", result.Retained);
        Assert.Contains(result.Warnings, warning => warning.Contains("target", StringComparison.Ordinal));
    }

    [Fact]
    public void Configured_rules_are_read_only_by_default_and_editable_when_enabled()
    {
        using var readOnly = new QueueMetadataStore();
        readOnly.SeedQueues(ConfigJsonParser.Parse(SimpleTopicConfig), Assert.Fail);
        var rule = new RuleConfiguration("route", new SqlRuleFilter("region = 'east'"), "SET version = 'edited'");
        Assert.Equal(TopicMutationResult.ConfigurationOwned, readOnly.TryUpdateRule("events", "all", rule));
        Assert.Equal(TopicMutationResult.ConfigurationOwned, readOnly.TryRemoveTopic("events"));

        using var editable = new QueueMetadataStore { AllowConfigurationEdits = true };
        editable.SeedQueues(ConfigJsonParser.Parse(SimpleTopicConfig), Assert.Fail);
        Assert.False(editable.IsConfigurationReadOnly(editable.GetTopic("events")!));
        Assert.Equal(TopicMutationResult.Success, editable.TryUpdateRule("events", "all", rule));
        var updated = editable.GetTopic("events")!.Configuration.Subscriptions[0].Rules[0];
        Assert.Equal("region = 'east'", Assert.IsType<SqlRuleFilter>(updated.Filter).Expression);

        var reloadConfig = ConfigJsonParser.Parse(
            SimpleTopicConfig.Replace("region = 'west'", "region = 'from-config'", StringComparison.Ordinal)
                .Replace("SET version = 'v1'", "SET version = 'from-config'", StringComparison.Ordinal));
        var result = editable.ApplyConfiguration(reloadConfig);
        Assert.True(result.Applied);
        Assert.Equal("region = 'east'",
            Assert.IsType<SqlRuleFilter>(editable.GetTopic("events")!.Configuration.Subscriptions[0].Rules[0].Filter).Expression);
        Assert.Contains("rule events/all/route", result.Retained);
    }

    [Fact]
    public void Diverged_concrete_topic_removal_survives_reload_and_restart()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-native-reload-");
        var path = Path.Combine(directory.FullName, "broker.db");
        try
        {
            using (var editable = new QueueMetadataStore(path) { AllowConfigurationEdits = true })
            {
                editable.SeedQueues(ConfigJsonParser.Parse(SimpleTopicConfig), Assert.Fail);
                Assert.Equal(TopicMutationResult.Success, editable.TryRemoveTopic("events"));
            }

            using var restarted = new QueueMetadataStore(path) { AllowConfigurationEdits = true };
            restarted.SeedQueues(ConfigJsonParser.Parse(SimpleTopicConfig), Assert.Fail);
            Assert.Null(restarted.GetTopic("events"));
            var result = restarted.ApplyConfiguration(ConfigJsonParser.Parse(SimpleTopicConfig));
            Assert.True(result.Applied);
            Assert.Null(restarted.GetTopic("events"));
            Assert.Contains("topic events", result.Retained);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static string QueueXml(string? forwardTo = null)
    {
        var ns = QueueMetadataStore.ServiceBusNamespace;
        XElement element = forwardTo is null
            ? new XElement(ns + "QueueDescription")
            : new XElement(ns + "QueueDescription", new XElement(ns + "ForwardTo", forwardTo));
        return element.ToString(SaveOptions.DisableFormatting);
    }
}
