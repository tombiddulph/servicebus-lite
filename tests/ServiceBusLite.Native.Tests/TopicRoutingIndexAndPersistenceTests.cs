using System.Text.Json;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class TopicRoutingIndexAndPersistenceTests
{
    private const string TopicDescription =
        """<TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><Status>Active</Status></TopicDescription>""";

    private static SubscriptionProperties DefaultSubProperties() => new(
        DeadLetteringOnMessageExpiration: false,
        DefaultMessageTimeToLive: null,
        LockDuration: null,
        MaxDeliveryCount: null,
        RequiresSession: false,
        ForwardDeadLetteredMessagesTo: null,
        ForwardTo: null);

    [Fact]
    public void Indexed_routing_matches_diagnostic_fallback_across_filter_types_actions_and_ordering()
    {
        const string config = """
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events","Subscriptions":[
              {"Name":"corr-subject","Rules":[
                {"Name":"s1","Properties":{"FilterType":"Correlation","CorrelationFilter":{"Label":"order"}}}
              ]},
              {"Name":"corr-prop-case","Rules":[
                {"Name":"exact-lower","Properties":{"FilterType":"Correlation","CorrelationFilter":{"Properties":{"region":"west"}}}},
                {"Name":"exact-upper","Properties":{"FilterType":"Correlation","CorrelationFilter":{"Properties":{"Region":"west"}}}}
              ]},
              {"Name":"sql-user-ci","Rules":[
                {"Name":"sql-region","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"user.REGION = 'west'"}}}
              ]},
              {"Name":"sql-int-and-bool","Rules":[
                {"Name":"num","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"tenant = 42 AND active = TRUE"}}}
              ]},
              {"Name":"never-match","Rules":[
                {"Name":"false-rule","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"0=1"}}}
              ]},
              {"Name":"mixed-order","Rules":[
                {"Name":"act-0","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"user.Region = 'west'"},"Action":{"SqlExpression":"SET tag = 'first-action'"}}},
                {"Name":"plain-1","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"sys.Label = 'order'"}}},
                {"Name":"act-2","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"user.Score >= 10"},"Action":{"SqlExpression":"SET tag = 'second-action'"}}},
                {"Name":"plain-3","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"1=1"}}}
              ]},
              {"Name":"default-sub"}
            ]}]}]}}
            """;

        using var indexedFixture = new RoutingFixture(config);
        using var historyStore = new QueueMetadataStore();
        historyStore.SeedQueues(ConfigJsonParser.Parse(config), static _ => { });
        var historyRegistry = new NativeEntityRegistry { History = new DiagnosticHistory() };
        using var historyRouting = new NativeRouting(historyStore, historyRegistry, sharedStorage: null);
        NativeTopicRuntime historyTopic = historyRouting.GetTopic("events");

        byte[] wire = RoutingMessages.Encode(
            messageId: "m-1",
            subject: "order",
            correlationId: "c-1",
            applicationProperties: new Dictionary<string, object?>
            {
                ["Region"] = "west",
                ["tenant"] = 42,
                ["active"] = true,
                ["Score"] = 15,
            });

        indexedFixture.Routing.Publish("events", wire);
        historyRouting.Publish("events", wire);

        NativeTopicRuntime indexedTopic = indexedFixture.Routing.GetTopic("events");
        foreach (string subName in indexedTopic.Subscriptions.Keys)
        {
            MessageQueue indexedQueue = indexedTopic.Subscriptions[subName];
            MessageQueue historyQueue = historyTopic.Subscriptions[subName];
            Assert.Equal(historyQueue.Count, indexedQueue.Count);
            List<ReceivedMessage> indexedMsgs = RoutingMessages.Receive(indexedQueue, indexedQueue.Count);
            List<ReceivedMessage> historyMsgs = RoutingMessages.Receive(historyQueue, historyQueue.Count);
            Assert.Equal(historyMsgs.Count, indexedMsgs.Count);
            for (int i = 0; i < indexedMsgs.Count; i++)
            {
                Assert.Equal(historyMsgs[i].Subject, indexedMsgs[i].Subject);
                Assert.Equal(historyMsgs[i].UserProperties.Count, indexedMsgs[i].UserProperties.Count);
                foreach (KeyValuePair<string, object?> pair in historyMsgs[i].UserProperties)
                {
                    Assert.Equal(pair.Value, indexedMsgs[i].UserProperties[pair.Key]);
                }
            }
        }

        // Verify exact semantic expectations on specific subscriptions:
        // Re-publish to assert counts directly
        indexedFixture.Routing.Publish("events", wire);
        Assert.Equal(1, indexedTopic.Subscriptions["corr-subject"].Count);
        Assert.Equal(1, indexedTopic.Subscriptions["corr-prop-case"].Count); // Only exact-upper matches "Region"
        Assert.Equal(1, indexedTopic.Subscriptions["sql-user-ci"].Count); // Case-insensitive SQL key matches "Region"
        Assert.Equal(1, indexedTopic.Subscriptions["sql-int-and-bool"].Count);
        Assert.Equal(0, indexedTopic.Subscriptions["never-match"].Count);
        Assert.Equal(1, indexedTopic.Subscriptions["default-sub"].Count);

        List<ReceivedMessage> mixed = RoutingMessages.Receive(indexedTopic.Subscriptions["mixed-order"], 3);
        Assert.Equal(3, mixed.Count);
        Assert.Equal("first-action", mixed[0].UserProperties["tag"]);
        Assert.False(mixed[1].UserProperties.ContainsKey("tag")); // single actionless copy in slot 1 (from plain-1, deduped with plain-3)
        Assert.Equal("second-action", mixed[2].UserProperties["tag"]);
    }

    [Fact]
    public void Indexed_routing_preserves_exact_case_precedence_for_case_colliding_application_properties()
    {
        const string config = """
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"colors","Subscriptions":[
              {"Name":"lower-red","Rules":[
                {"Name":"r1","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"color = 'red'"}}}
              ]},
              {"Name":"upper-blue","Rules":[
                {"Name":"r1","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"COLOR = 'blue'"}}}
              ]},
              {"Name":"upper-red","Rules":[
                {"Name":"r1","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"COLOR = 'red'"}}}
              ]}
            ]}]}]}}
            """;

        using var indexedFixture = new RoutingFixture(config);
        using var historyStore = new QueueMetadataStore();
        historyStore.SeedQueues(ConfigJsonParser.Parse(config), static _ => { });
        var historyRegistry = new NativeEntityRegistry { History = new DiagnosticHistory() };
        using var historyRouting = new NativeRouting(historyStore, historyRegistry, sharedStorage: null);

        byte[] wire = RoutingMessages.Encode(
            messageId: "case-collision-1",
            applicationProperties: new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["color"] = "red",
                ["COLOR"] = "blue",
            });

        indexedFixture.Routing.Publish("colors", wire);
        historyRouting.Publish("colors", wire);

        NativeTopicRuntime indexedTopic = indexedFixture.Routing.GetTopic("colors");
        NativeTopicRuntime historyTopic = historyRouting.GetTopic("colors");

        Assert.Equal(1, indexedTopic.Subscriptions["lower-red"].Count);
        Assert.Equal(1, indexedTopic.Subscriptions["upper-blue"].Count);
        Assert.Equal(0, indexedTopic.Subscriptions["upper-red"].Count);

        foreach (string subName in indexedTopic.Subscriptions.Keys)
        {
            Assert.Equal(historyTopic.Subscriptions[subName].Count, indexedTopic.Subscriptions[subName].Count);
        }
    }

    [Fact]
    public void Actionless_fanout_copies_are_isolated_from_action_mutations_and_received_binary_edits()
    {
        using var store = new QueueMetadataStore();
        var registry = new NativeEntityRegistry();
        using var routing = new NativeRouting(store, registry, sharedStorage: null);

        var subs = new List<SubscriptionConfiguration>();
        for (int i = 0; i < 20; i++)
        {
            subs.Add(new SubscriptionConfiguration($"plain-{i}", DefaultSubProperties(), [], CreateDefaultRuleWhenEmpty: true));
        }

        subs.Add(new SubscriptionConfiguration(
            "acted-user",
            DefaultSubProperties(),
            [new RuleConfiguration("mutate", new SqlRuleFilter("1=1"), "SET region = 'changed'; SET added = 'yes'")],
            CreateDefaultRuleWhenEmpty: false));
        subs.Add(new SubscriptionConfiguration(
            "acted-sys",
            DefaultSubProperties(),
            [new RuleConfiguration("relabel", new SqlRuleFilter("1=1"), "SET sys.Label = 'relabeled'; REMOVE region")],
            CreateDefaultRuleWhenEmpty: false));

        var topic = new TopicConfiguration(
            "fanout",
            new TopicProperties(null, null, null),
            subs);
        Assert.Equal(TopicMutationResult.Success,
            store.TryAddTopic(new TopicMetadata("fanout", TopicDescription, topic, IsConfigurationOwned: false)));

        byte[] wire = RoutingMessages.Encode(
            messageId: "iso-1",
            subject: "orig",
            applicationProperties: new Dictionary<string, object?>
            {
                ["region"] = "west",
                ["binary"] = new byte[] { 10, 20, 30 },
            });

        routing.Publish("fanout", wire);
        NativeTopicRuntime runtime = routing.GetTopic("fanout");

        ReceivedMessage actedUser = Assert.Single(RoutingMessages.Receive(runtime.Subscriptions["acted-user"], 1));
        Assert.Equal("changed", actedUser.UserProperties["region"]);
        Assert.Equal("yes", actedUser.UserProperties["added"]);
        Assert.Equal("orig", actedUser.Subject);

        ReceivedMessage actedSys = Assert.Single(RoutingMessages.Receive(runtime.Subscriptions["acted-sys"], 1));
        Assert.Equal("relabeled", actedSys.Subject);
        Assert.False(actedSys.UserProperties.ContainsKey("region"));

        ReceivedMessage firstPlain = Assert.Single(RoutingMessages.Receive(runtime.Subscriptions["plain-0"], 1));
        Assert.Equal("west", firstPlain.UserProperties["region"]);
        Assert.False(firstPlain.UserProperties.ContainsKey("added"));
        ((byte[])firstPlain.UserProperties["binary"]!)[0] = 99;

        for (int i = 1; i < 20; i++)
        {
            ReceivedMessage otherPlain = Assert.Single(RoutingMessages.Receive(runtime.Subscriptions[$"plain-{i}"], 1));
            Assert.Equal("west", otherPlain.UserProperties["region"]);
            Assert.Equal("orig", otherPlain.Subject);
            Assert.Equal(new byte[] { 10, 20, 30 }, Assert.IsType<byte[]>(otherPlain.UserProperties["binary"]));
        }
    }

    [Fact]
    public void Incremental_sqlite_topic_subscription_and_rule_mutations_round_trip_on_reload()
    {
        string dbPath = Path.Combine(Path.GetTempPath(), $"sbl-inc-meta-{Guid.NewGuid():N}.db");
        try
        {
            using (var store = new QueueMetadataStore(dbPath))
            {
                var registry = new NativeEntityRegistry();
                using var routing = new NativeRouting(store, registry, sharedStorage: null);

                var initial = new TopicConfiguration("orders", new TopicProperties(null, null, null), []);
                Assert.Equal(TopicMutationResult.Success,
                    store.TryAddTopic(new TopicMetadata("orders", TopicDescription, initial, IsConfigurationOwned: false)));

                Assert.Equal(TopicMutationResult.Success,
                    store.TryAddSubscription("orders", new SubscriptionConfiguration("sub-a", DefaultSubProperties(), [], true)));
                Assert.Equal(TopicMutationResult.Success,
                    store.TryAddSubscription("orders", new SubscriptionConfiguration("sub-b", DefaultSubProperties(), [], true)));
                Assert.Equal(TopicMutationResult.Success,
                    store.TryAddSubscription("orders", new SubscriptionConfiguration("sub-c", DefaultSubProperties(), [], true)));

                // Add 25 rules to sub-a (first add materializes $Default at ordinal 0)
                for (int i = 0; i < 25; i++)
                {
                    Assert.Equal(TopicMutationResult.Success,
                        store.TryAddRule("orders", "sub-a", new RuleConfiguration(
                            $"rule-{i:D2}",
                            new SqlRuleFilter($"region = 'r-{i}'"),
                            i % 5 == 0 ? $"SET bucket = {i}" : null)));
                }

                // Update $Default and a custom rule, then remove middle rule and $Default
                Assert.Equal(TopicMutationResult.Success,
                    store.TryUpdateRule("orders", "sub-a", new RuleConfiguration("$Default", new SqlRuleFilter("0=1"), null)));
                Assert.Equal(TopicMutationResult.Success,
                    store.TryUpdateRule("orders", "sub-a", new RuleConfiguration("rule-05", new SqlRuleFilter("region = 'updated'"), "SET bucket = 99")));
                Assert.Equal(TopicMutationResult.Success,
                    store.TryRemoveRule("orders", "sub-a", "rule-10"));
                Assert.Equal(TopicMutationResult.Success,
                    store.TryRemoveRule("orders", "sub-a", "$Default"));

                // Add correlation rule to sub-b and update sub-b properties
                using var doc = JsonDocument.Parse("\"gold\"");
                Assert.Equal(TopicMutationResult.Success,
                    store.TryAddRule("orders", "sub-b", new RuleConfiguration(
                        "vip",
                        new CorrelationRuleFilter(null, null, "priority", null, null, null, null, null,
                            new Dictionary<string, JsonElement> { ["tier"] = doc.RootElement.Clone() }),
                        null)));
                Assert.Equal(TopicMutationResult.Success,
                    store.TryRemoveRule("orders", "sub-b", "$Default"));
                Assert.Equal(TopicMutationResult.Success,
                    store.TryUpdateSubscription("orders", new SubscriptionConfiguration(
                        "sub-b",
                        DefaultSubProperties() with { MaxDeliveryCount = 7 },
                        [],
                        true)));

                // Remove middle subscription sub-b? Keep sub-b, remove sub-c after adding sub-d to test ordinal shift
                Assert.Equal(TopicMutationResult.Success,
                    store.TryAddSubscription("orders", new SubscriptionConfiguration("sub-d", DefaultSubProperties(), [], true)));
                Assert.Equal(TopicMutationResult.Success,
                    store.TryRemoveSubscription("orders", "sub-c"));
            }

            // Reopen a brand new store from the SQLite file and verify everything matches
            using (var reopened = new QueueMetadataStore(dbPath))
            {
                TopicMetadata? topic = reopened.GetTopic("orders");
                Assert.NotNull(topic);
                Assert.Equal(["sub-a", "sub-b", "sub-d"], topic.Configuration.Subscriptions.Select(s => s.Name));

                SubscriptionConfiguration subA = topic.Configuration.Subscriptions[0];
                Assert.Equal(24, subA.Rules.Count);
                Assert.Equal("rule-00", subA.Rules[0].Name);
                Assert.Equal("rule-05", subA.Rules[5].Name);
                Assert.Equal("region = 'updated'", Assert.IsType<SqlRuleFilter>(subA.Rules[5].Filter).Expression);
                Assert.Equal("SET bucket = 99", subA.Rules[5].ActionExpression);
                Assert.DoesNotContain(subA.Rules, r => r.Name is "rule-10" or "$Default");

                SubscriptionConfiguration subB = topic.Configuration.Subscriptions[1];
                Assert.Equal(7, subB.Properties.MaxDeliveryCount);
                RuleConfiguration vip = Assert.Single(subB.Rules);
                Assert.Equal("vip", vip.Name);
                CorrelationRuleFilter corr = Assert.IsType<CorrelationRuleFilter>(vip.Filter);
                Assert.Equal("priority", corr.Label);
                Assert.Equal("gold", corr.Properties["tier"].GetString());

                // Verify live routing works on the reloaded topology
                var registry = new NativeEntityRegistry();
                using var routing = new NativeRouting(reopened, registry, sharedStorage: null);
                routing.Publish("orders", RoutingMessages.Encode(
                    subject: "priority",
                    applicationProperties: new Dictionary<string, object?> { ["region"] = "updated", ["tier"] = "gold" }));

                NativeTopicRuntime runtime = routing.GetTopic("orders");
                ReceivedMessage msgA = Assert.Single(RoutingMessages.Receive(runtime.Subscriptions["sub-a"], 1));
                Assert.Equal(99L, msgA.UserProperties["bucket"]);
                Assert.Single(RoutingMessages.Receive(runtime.Subscriptions["sub-b"], 1));
                Assert.Single(RoutingMessages.Receive(runtime.Subscriptions["sub-d"], 1));
            }
        }
        finally
        {
            foreach (string suffix in new[] { "", "-wal", "-shm" })
            {
                string path = dbPath + suffix;
                if (File.Exists(path))
                {
                    File.Delete(path);
                }
            }
        }
    }
}
