using System.Text;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Management;
using Xunit;
using Sdk = Azure.Messaging.ServiceBus.Administration;

namespace ServiceBusLite.Conformance.Administration;

[Collection("explorer-host")]
public sealed class ConfigurationPreviewTests
{
    private static string Sample => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Config.json"));

    [Fact]
    public void Sample_and_individual_definitions_seed_a_fresh_broker()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(Sample), Assert.Fail);
        var preview = new ConfigurationPreview(store);
        Assert.Empty(preview.Compare(Encoding.UTF8.GetBytes(Sample)));
        var export = preview.Export();
        Assert.Empty(export.Warnings);
        Assert.Empty(preview.Compare(export.Json));
        using var fresh = Seed(export);
        Assert.Equal(store.Get("orders"), fresh.Get("orders"));
        Assert.Single(Route(fresh, "all", "east"));
        Assert.Empty(Route(fresh, "west", "east"));
        Assert.Equal("yes", Assert.Single(Route(fresh, "west", "west")).ApplicationProperties["routed"]);

        var definitions = preview.ListDefinitions();
        Assert.Equal(5, definitions.Count);
        foreach (var target in definitions)
        {
            using var single = Seed(preview.Export(target));
            Assert.Equal(target.IsQueue, single.Get("orders") is not null);
            Assert.Equal(!target.IsQueue, single.GetTopic("events") is not null);
            if (target.Subscription is not null)
            {
                Assert.Equal(target.Subscription, Assert.Single(single.GetTopic("events")!.Configuration.Subscriptions).Name);
            }
        }
        Assert.Throws<ManagementException>(() => preview.Export(new("events", false, "west", "missing")));
    }

    [Fact]
    public async Task Sdk_filters_actions_and_empty_subscription_preserve_routing()
    {
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(5672, store);
        await using var adminServer = await QueueAdministrationServer.StartAsync(store);
        await using var server = await ExplorerHostFixture.StartAsync(host.CreateManagementReader(), store);
        var admin = new Sdk.ServiceBusAdministrationClient(
            $"Endpoint=sb://127.0.0.1:{adminServer.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new Sdk.ServiceBusAdministrationClientOptions { Retry = { MaxRetries = 0 } });
        await admin.CreateQueueAsync(new Sdk.CreateQueueOptions("orders")
        {
            UserMetadata = "Endpoint=sb://private;SharedAccessKey=secret;",
            MaxDeliveryCount = 7
        });
        await admin.CreateTopicAsync("events");
        await admin.CreateSubscriptionAsync("events", "workers");
        await admin.DeleteRuleAsync("events", "workers", Sdk.RuleProperties.DefaultRuleName);
        var preview = new ConfigurationPreview(store);
        var empty = preview.Export();
        Assert.Contains("match-none", Assert.Single(empty.Warnings));
        using (var fresh = Seed(empty))
        {
            Assert.Empty(Route(fresh, "workers", "west"));
        }

        await admin.CreateRuleAsync("events", "workers", new Sdk.CreateRuleOptions("sql", new Sdk.SqlRuleFilter("region = 'west'"))
        {
            Action = new Sdk.SqlRuleAction("SET routed = 'yes'")
        });
        var correlation = new Sdk.CorrelationRuleFilter { CorrelationId = "abc" };
        correlation.ApplicationProperties["number"] = 42;
        await admin.CreateRuleAsync("events", "workers", new Sdk.CreateRuleOptions("corr", correlation));
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        var page = await http.GetStringAsync("/$explorer/configuration");
        Assert.Contains("Rule: events/workers/corr", page);
        Assert.Contains("Validate and compare", page);
        Assert.DoesNotContain("secret", page);
        var export = preview.Export();
        Assert.DoesNotContain("secret", Encoding.UTF8.GetString(export.Json));
        Assert.Contains(preview.Compare(export.Json), item => item.Contains("ownership conflict"));
        using var seeded = Seed(export);
        Assert.Equal(7, QueueMetadataOptionsMapper.Parse(seeded.Get("orders")!.DescriptionXml).MaxDeliveryCount);
        Assert.Equal(2, Route(seeded, "workers", "west").Count);
        Assert.Single(Route(seeded, "workers", "east"));
        using var sql = Seed(preview.Export(new("events", false, "workers", "sql")));
        Assert.Empty(Route(sql, "workers", "east"));
        Assert.Equal("yes", Assert.Single(Route(sql, "workers", "west")).ApplicationProperties["routed"]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Validation_and_differences_are_read_only_and_use_active_limits(bool durable)
    {
        var directory = Directory.CreateTempSubdirectory("sbl-preview-");
        try
        {
            var path = durable ? Path.Combine(directory.FullName, "private.db") : null;
            using var store = new QueueMetadataStore(path, new SqlOptions { MaxLength = 3 });
            store.SeedQueues(ConfigJsonParser.Parse("""{"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{"Name":"orders"}]}]}}"""), Assert.Fail);
            var preview = new ConfigurationPreview(store);
            var before = preview.Export().Json;
            var changes = preview.Compare("""
                {"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{"Name":"ORDERS","Properties":{"MaxDeliveryCount":4}}],
                  "Topics":[{"Name":"events","Subscriptions":[{"Name":"workers"}]}]}]}}
                """u8.ToArray());
            Assert.Contains(changes, c => c.Contains("retains MaxDeliveryCount"));
            Assert.Contains(changes, c => c.Contains("events/workers: missing from broker"));
            Assert.Contains(preview.Compare("""{"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"orders"}]}]}}"""u8.ToArray()),
                c => c.Contains("conflicts with a live queue"));
            Reject(Encoding.UTF8.GetBytes(Sample), "Invalid SQL");
            Reject(Encoding.UTF8.GetBytes(Sample.Replace("PT1H", "private")), "ISO-8601");
            Reject("""{"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{"Name":"health"}]}]}}"""u8.ToArray(), "Invalid queue");
            Reject("""{"private":true}"""u8.ToArray(), "Unsupported property");
            Reject("{"u8.ToArray(), "Invalid JSON");
            Reject([0xff], "UTF-8");
            Reject(new byte[IConfigurationPreview.MaxBytes + 1], "1 MiB");
            Assert.Equal(before, preview.Export().Json);
            Assert.All(directory.GetFiles(), file => Assert.StartsWith("private.db", file.Name));

            void Reject(byte[] file, string reason)
            {
                var ex = Assert.Throws<ManagementException>(() => preview.Compare(file));
                Assert.Equal(ManagementError.InvalidRequest, ex.Error);
                Assert.Contains(reason, ex.Message);
                Assert.DoesNotContain("private", ex.Message);
            }
        }
        finally
        {
            directory.Delete(true);
        }
    }

    private static QueueMetadataStore Seed(ConfigurationExport export)
    {
        var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(Encoding.UTF8.GetString(export.Json)), Assert.Fail);
        return store;
    }

    private static IReadOnlyList<RoutedMessage> Route(QueueMetadataStore store, string subscription, string region)
    {
        var sub = store.GetTopic("events")!.Configuration.Subscriptions.Single(s => s.Name == subscription);
        return SubscriptionRouter.FromConfiguration(sub, store.SqlOptions).Route(
            new Dictionary<string, object?> { ["CorrelationId"] = "abc" },
            new Dictionary<string, object?> { ["region"] = region, ["number"] = 42 });
    }
}
