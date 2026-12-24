using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

public sealed class RuleManagerTests
{
    private static readonly EntityTarget Target = new(EntityKind.Subscription, "all", "events");

    [Fact]
    public async Task Changes_reach_sdk_and_live_routes_and_last_rule_removal_survives_restart()
    {
        var work = Directory.CreateTempSubdirectory("sbl-rules-");
        var path = Path.Combine(work.FullName, "rules.db");
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;
            using (var store = new QueueMetadataStore(path))
            {
                using var socket = new TcpListener(IPAddress.Loopback, 0);
                socket.Start();
                using var host = new AmqpHost(((IPEndPoint)socket.LocalEndpoint).Port, store);
                socket.Stop();
                host.Start();
                await using var server = await QueueAdministrationServer.StartAsync(store);
                var sdk = new ServiceBusAdministrationClient(
                    $"Endpoint=sb://127.0.0.1:{server.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
                var manager = await CreateAsync(store);
                var reader = host.CreateManagementReader();
                var topic = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), ct)).Items).Id;
                var sub = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Subscription, topic), ct)).Items).Id;
                var set = await manager.GetAsync(Target, ct);
                Assert.False(set.ImplicitMatchAll);
                Assert.Equal("$Default", Assert.Single(set.Rules).Name);
                var properties = new Dictionary<string, PropertyValue>
                {
                    ["region"] = new("string", "west"),
                    ["count"] = new("int", "7"),
                    ["paid"] = new("boolean", "true")
                };
                var rule = new RuleDefinition("$Default", Correlation: new(Subject: "notice", ApplicationProperties: properties));
                set = await manager.UpdateAsync(new(Target, set.Version, rule), ct);
                Assert.Equal(properties, Assert.Single(set.Rules).Correlation!.ApplicationProperties);
                var sdkRule = (await sdk.GetRuleAsync("events", "all", "$Default", ct)).Value;
                var correlation = Assert.IsType<CorrelationRuleFilter>(sdkRule.Filter);
                Assert.Equal("notice", correlation.Subject);
                Assert.Equal(true, correlation.ApplicationProperties["paid"]);
                var sender = (IMessageSender)reader;
                var message = new SendRequest(topic, default, properties, Subject: "notice");
                await sender.SendAsync(message with { Subject = null }, ct);
                await sender.SendAsync(message with
                {
                    ApplicationProperties = new Dictionary<string, PropertyValue>(properties) { ["count"] = new("string", "7") }
                }, ct);
                Assert.Equal(0, (await reader.GetCountsAsync(sub, ct)).Active);
                await sender.SendAsync(message, ct);
                Assert.Equal(1, (await reader.GetCountsAsync(sub, ct)).Active);

                var sql = new RuleDefinition("copy", "region = 'west'", "SET reason = 'matched'; SET absent = missing");
                var trial = manager.Simulate(sql, new Dictionary<string, JsonElement> { ["region"] = JsonElement.Parse("\"west\"") });
                Assert.True(trial.Matched);
                Assert.Equal(new PropertyValue("null", null), trial.Changes["absent"]);
                Assert.Equal(new PropertyValue("string", "matched"), trial.Changes["reason"]);
                Assert.False(manager.Simulate(sql, new Dictionary<string, JsonElement>()).Matched);
                Assert.Equal(1, (await reader.GetCountsAsync(sub, ct)).Active);
                set = await manager.CreateAsync(new(Target, set.Version, sql), ct);
                await sender.SendAsync(message, ct);
                var rows = (await reader.ListMessagesAsync(new(sub), ct)).Items;
                Assert.Equal(3, rows.Count);
                var copy = await reader.GetMessageAsync(rows[^1].Key, ct);
                Assert.Equal("matched", copy.ApplicationProperties["reason"].Value);
                Assert.Equal("null", copy.ApplicationProperties["absent"].Type);
                Assert.False((await reader.GetMessageAsync(rows[^2].Key, ct)).ApplicationProperties.ContainsKey("reason"));

                await sdk.DeleteRuleAsync("events", "all", "$Default", ct);
                await Reject(ManagementError.StaleTarget, () => manager.DeleteAsync(new(Target, set.Version, "copy", "copy"), ct));
                set = await manager.GetAsync(Target, ct);
                set = await manager.DeleteAsync(new(Target, set.Version, "copy", "copy"), ct);
                Assert.False(set.ImplicitMatchAll);
                Assert.Empty(set.Rules);
                await sender.SendAsync(message, ct);
                Assert.Equal(3, (await reader.GetCountsAsync(sub, ct)).Active);
            }
            using var reopened = new QueueMetadataStore(path);
            var restored = await new RuleManager(reopened).GetAsync(Target, ct);
            Assert.False(restored.ImplicitMatchAll);
            Assert.Empty(restored.Rules);
        }
        finally
        {
            work.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Simulate_matches_case_insensitive_system_names_quoted_identifiers_and_escaped_like()
    {
        using var store = new QueueMetadataStore();
        var manager = await CreateAsync(store);
        var rule = new RuleDefinition(
            "quoted",
            """
            sys.label = 'urgent' AND sys.SUBJECT = 'urgent' AND sys.partitionkey = 'pk-1' AND "Order Type" = 'priority' AND [HR-EmployeeID] LIKE 'E!_42' ESCAPE '!'
            """,
            """
            SET region = 'north'; SET copy = region
            """);
        var sample = new Dictionary<string, JsonElement>
        {
            ["sys.label"] = JsonElement.Parse("\"urgent\""),
            ["sys.SUBJECT"] = JsonElement.Parse("\"urgent\""),
            ["sys.partitionkey"] = JsonElement.Parse("\"pk-1\""),
            ["Order Type"] = JsonElement.Parse("\"priority\""),
            ["HR-EmployeeID"] = JsonElement.Parse("\"E_42\""),
            ["Region"] = JsonElement.Parse("\"west\"")
        };

        var trial = manager.Simulate(rule, sample);

        Assert.True(trial.Matched);
        Assert.Equal(new PropertyValue("string", "north"), trial.Changes["Region"]);
        Assert.Equal(new PropertyValue("string", "north"), trial.Changes["copy"]);
        Assert.False(manager.Simulate(rule, new Dictionary<string, JsonElement>
        {
            ["sys.label"] = JsonElement.Parse("\"routine\""),
            ["sys.SUBJECT"] = JsonElement.Parse("\"routine\""),
            ["sys.partitionkey"] = JsonElement.Parse("\"pk-1\""),
            ["Order Type"] = JsonElement.Parse("\"priority\""),
            ["HR-EmployeeID"] = JsonElement.Parse("\"E_42\""),
            ["Region"] = JsonElement.Parse("\"west\"")
        }).Matched);
    }

    [Fact]
    public async Task Invalid_rules_limits_and_failed_preconditions_leave_the_original_version_untouched()
    {
        using var store = new QueueMetadataStore(sqlOptions: new() { MaxLength = 20, MaxExpressions = 1 });
        var manager = await CreateAsync(store);
        var before = await manager.GetAsync(Target, default);
        Assert.Equal(20, before.MaxSqlLength);
        Assert.Equal(1, before.MaxSqlExpressions);
        var original = Assert.Single(before.Rules);
        foreach (var rule in new RuleDefinition[]
        {
            new("bad", "a = 1 AND b = 2"), new("bad", "a = 'more than twenty characters'"),
            new("bad", "a ="), new("bad", "1=1", "SET a=1; SET b=2"), new("bad", "1=1", "SET sys.Subject = 1"),
            new("bad", "1=1", "SET reason = 'too long'"), new("bad", "1=1", Correlation: new()),
            new("bad", SqlAction: "SET a=1", Correlation: new()), new("bad"), new("a/b", "1=1"),
            new("$default", "1=1"), new("bad", Correlation: new(ApplicationProperties:
                new Dictionary<string, PropertyValue> { ["absent"] = new("string", null) })),
            new("bad", Correlation: new(ApplicationProperties:
                new Dictionary<string, PropertyValue> { ["width"] = new("long", "7") })),
            new("bad", Correlation: new(ApplicationProperties:
                new Dictionary<string, PropertyValue> { ["huge"] = new("double", "1e999") }))
        })
        {
            await Reject(ManagementError.InvalidRequest, () => manager.CreateAsync(new(Target, before.Version, rule), default));
        }

        await Reject(ManagementError.InvalidRequest, () => manager.UpdateAsync(new(Target, "", original), default));
        await Reject(ManagementError.NotFound, () => manager.UpdateAsync(new(Target, before.Version, new("new", "1=1")), default));
        await Reject(ManagementError.InvalidRequest, () =>
            manager.DeleteAsync(new(Target, before.Version, original.Name, "$default"), default));
        Assert.Equal(before.Version, (await manager.GetAsync(Target, default)).Version);
        var after = await manager.CreateAsync(new(Target, before.Version, original with { Name = "copy" }), default);
        Assert.Equal(2, after.Rules.Count);
        await Reject(ManagementError.StaleTarget, () => manager.UpdateAsync(new(Target, before.Version, original), default));
        await Reject(ManagementError.StaleTarget, () => manager.CreateAsync(new(Target, before.Version, original), default));
    }

    [Fact]
    public async Task Configured_subscriptions_expose_implicit_and_explicit_rules_and_reject_all_writes()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(Broker.Configuration.ConfigJsonParser.Parse(
            await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json"))), Assert.Fail);
        var manager = new RuleManager(store);
        var all = await manager.GetAsync(Target, default);
        Assert.True(all.ConfigurationOwned);
        Assert.True(all.ImplicitMatchAll);
        Assert.Empty(all.Rules);
        var west = await manager.GetAsync(Target with { Name = "west" }, default);
        Assert.False(west.ImplicitMatchAll);
        var rule = Assert.Single(west.Rules);
        await Reject(ManagementError.InvalidRequest, () => manager.CreateAsync(new(Target, all.Version, rule), default));
        await Reject(ManagementError.InvalidRequest, () => manager.UpdateAsync(new(west.Target, west.Version, rule), default));
        await Reject(ManagementError.InvalidRequest, () =>
            manager.DeleteAsync(new(west.Target, west.Version, rule.Name, rule.Name), default));
    }

    private static async Task<RuleManager> CreateAsync(QueueMetadataStore store)
    {
        var entities = new EntityManager(store);
        var topic = await entities.CreateAsync(new(new(EntityKind.Topic, "events")), default);
        await entities.CreateAsync(new(Target, ParentVersion: topic.Version), default);
        return new(store);
    }

    private static async Task Reject(ManagementError error, Func<Task> operation) =>
        Assert.Equal(error, (await Assert.ThrowsAsync<ManagementException>(operation)).Error);
}
