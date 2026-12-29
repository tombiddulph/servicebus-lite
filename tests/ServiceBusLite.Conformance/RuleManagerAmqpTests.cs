using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;
using BrokerRuleConfiguration = ServiceBusLite.Broker.Configuration.RuleConfiguration;
using BrokerSqlRuleFilter = ServiceBusLite.Broker.Configuration.SqlRuleFilter;

namespace ServiceBusLite.Conformance;

public sealed class RuleManagerAmqpTests
{
    [Fact]
    public async Task Rule_manager_round_trips_filters_and_actions()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        using var store = new QueueMetadataStore();
        await CreateSubscriptionAsync(store, ct);
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var client = CreateClient(port);
        await using var rules = client.CreateRuleManager("events", "all");

        await rules.DeleteRuleAsync("$Default", ct);
        var correlation = new CorrelationRuleFilter("corr-1")
        {
            Subject = "notice",
            ContentType = "application/json",
        };
        correlation.ApplicationProperties["region"] = "west";
        correlation.ApplicationProperties["count"] = 7;
        correlation.ApplicationProperties["paid"] = true;
        correlation.ApplicationProperties["price"] = 12.340000000000000000000000001m;
        await rules.CreateRuleAsync("true", new TrueRuleFilter(), ct);
        await rules.CreateRuleAsync("false", new FalseRuleFilter(), ct);
        await rules.CreateRuleAsync(new CreateRuleOptions("sql", new SqlRuleFilter("region = 'west'"))
        {
            Action = new SqlRuleAction("SET routed = 'yes'")
        }, ct);
        await rules.CreateRuleAsync(new CreateRuleOptions("corr", correlation), ct);

        var listed = await GetRulesAsync(rules, ct);
        Assert.Equal(["true", "false", "sql", "corr"], listed.Select(rule => rule.Name));
        Assert.IsType<TrueRuleFilter>(listed[0].Filter);
        Assert.IsType<FalseRuleFilter>(listed[1].Filter);
        var sql = Assert.IsType<SqlRuleFilter>(listed[2].Filter);
        Assert.Equal("region = 'west'", sql.SqlExpression);
        var action = Assert.IsType<SqlRuleAction>(listed[2].Action);
        Assert.Equal("SET routed = 'yes'", action.SqlExpression);
        var storedCorrelation = Assert.IsType<CorrelationRuleFilter>(listed[3].Filter);
        Assert.Equal("corr-1", storedCorrelation.CorrelationId);
        Assert.Equal("notice", storedCorrelation.Subject);
        Assert.Equal("application/json", storedCorrelation.ContentType);
        Assert.Equal("west", storedCorrelation.ApplicationProperties["region"]);
        Assert.Equal(7, storedCorrelation.ApplicationProperties["count"]);
        Assert.Equal(true, storedCorrelation.ApplicationProperties["paid"]);
        Assert.Equal(12.340000000000000000000000001m, storedCorrelation.ApplicationProperties["price"]);
        Assert.Null(listed[3].Action);
    }

    [Fact]
    public async Task Get_rules_enumerates_multiple_pages_with_skip_and_top()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        using var store = new QueueMetadataStore();
        await CreateSubscriptionAsync(store, ct);
        Assert.Equal(TopicMutationResult.Success, store.TryRemoveRule("events", "all", "$Default"));
        for (int index = 0; index < 101; index++)
        {
            Assert.Equal(TopicMutationResult.Success, store.TryAddRule("events", "all",
                new BrokerRuleConfiguration($"r{index:D3}", new BrokerSqlRuleFilter("1=1"), null)));
        }

        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var client = CreateClient(port);
        await using var rules = client.CreateRuleManager("events", "all");

        var listed = await GetRulesAsync(rules, ct);
        Assert.Equal(101, listed.Count);
        Assert.Equal("r000", listed[0].Name);
        Assert.Equal("r099", listed[99].Name);
        Assert.Equal("r100", listed[100].Name);
        Assert.Equal(101, listed.Select(rule => rule.Name).Distinct(StringComparer.Ordinal).Count());
    }

    [Fact]
    public async Task Live_topic_routing_follows_added_and_removed_rules()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        using var store = new QueueMetadataStore();
        await CreateSubscriptionAsync(store, ct);
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("events");
        await using var receiver = client.CreateReceiver("events", "all");
        await using var rules = client.CreateRuleManager("events", "all");

        await rules.DeleteRuleAsync("$Default", ct);
        Assert.Empty(await GetRulesAsync(rules, ct));
        await rules.CreateRuleAsync(new CreateRuleOptions("west", new SqlRuleFilter("region = 'west'"))
        {
            Action = new SqlRuleAction("SET routed = 'yes'")
        }, ct);

        await sender.SendMessageAsync(new ServiceBusMessage("west-hit")
        {
            ApplicationProperties = { ["region"] = "west" }
        }, ct);
        var hit = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(hit);
        Assert.Equal("west-hit", hit.Body.ToString());
        Assert.Equal("yes", hit.ApplicationProperties["routed"]);
        await receiver.CompleteMessageAsync(hit, ct);

        await sender.SendMessageAsync(new ServiceBusMessage("east-miss")
        {
            ApplicationProperties = { ["region"] = "east" }
        }, ct);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

        await rules.DeleteRuleAsync("west", ct);
        await sender.SendMessageAsync(new ServiceBusMessage("west-after-delete")
        {
            ApplicationProperties = { ["region"] = "west" }
        }, ct);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [Fact]
    public async Task Duplicate_missing_invalid_rule_errors_map_to_sdk_failures()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        using var store = new QueueMetadataStore();
        await CreateSubscriptionAsync(store, ct);
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var client = CreateClient(port);
        await using var rules = client.CreateRuleManager("events", "all");

        await rules.CreateRuleAsync("dup", new TrueRuleFilter(), ct);
        var duplicate = await Assert.ThrowsAsync<ServiceBusException>(() =>
            rules.CreateRuleAsync("dup", new TrueRuleFilter(), ct));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityAlreadyExists, duplicate.Reason);
        Assert.False(duplicate.IsTransient);

        var missing = await Assert.ThrowsAsync<ServiceBusException>(() =>
            rules.DeleteRuleAsync("missing", ct));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, missing.Reason);
        Assert.False(missing.IsTransient);

        await Assert.ThrowsAnyAsync<Exception>(() =>
            rules.CreateRuleAsync("bad", new SqlRuleFilter("region ="), ct));
        var listed = await GetRulesAsync(rules, ct);
        Assert.DoesNotContain(listed, rule => rule.Name == "bad");
        Assert.Single(listed, rule => rule.Name == "dup");
    }

    [Fact]
    public async Task Rules_persist_and_route_after_sqlite_restart()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-amqp-rules-");
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;
            var databasePath = Path.Combine(directory.FullName, "broker.db");
            var port = GetFreeLoopbackPort();
            using (var store = new QueueMetadataStore(databasePath))
            {
                await CreateSubscriptionAsync(store, ct);
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = CreateClient(port);
                await using var rules = client.CreateRuleManager("events", "all");
                await rules.DeleteRuleAsync("$Default", ct);
                await rules.CreateRuleAsync("west", new SqlRuleFilter("region = 'west'"), ct);
            }

            using (var store = new QueueMetadataStore(databasePath))
            {
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = CreateClient(port);
                await using var rules = client.CreateRuleManager("events", "all");
                var listed = await GetRulesAsync(rules, ct);
                var rule = Assert.Single(listed);
                Assert.Equal("west", rule.Name);
                Assert.Equal("region = 'west'", Assert.IsType<SqlRuleFilter>(rule.Filter).SqlExpression);

                await using var sender = client.CreateSender("events");
                await using var receiver = client.CreateReceiver("events", "all");
                await sender.SendMessageAsync(new ServiceBusMessage("after-restart")
                {
                    ApplicationProperties = { ["region"] = "west" }
                }, ct);
                var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                Assert.NotNull(received);
                Assert.Equal("after-restart", received.Body.ToString());
                await receiver.CompleteMessageAsync(received, ct);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Canceling_missing_or_already_cancelled_schedules_returns_message_not_found()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        var due = DateTimeOffset.UtcNow.AddMinutes(10);
        var first = await sender.ScheduleMessageAsync(new ServiceBusMessage("first"), due, ct);
        var second = await sender.ScheduleMessageAsync(new ServiceBusMessage("second"), due, ct);

        var missing = await Assert.ThrowsAsync<ServiceBusException>(() =>
            sender.CancelScheduledMessageAsync(long.MaxValue, ct));
        Assert.Equal(ServiceBusFailureReason.MessageNotFound, missing.Reason);
        Assert.False(missing.IsTransient);

        var missingBatch = await Assert.ThrowsAsync<ServiceBusException>(() =>
            sender.CancelScheduledMessagesAsync([first, long.MaxValue], ct));
        Assert.Equal(ServiceBusFailureReason.MessageNotFound, missingBatch.Reason);
        Assert.False(missingBatch.IsTransient);

        // The failed batch is all-or-nothing; both real schedules are still cancelable.
        await sender.CancelScheduledMessagesAsync([first, second], ct);

        var repeated = await Assert.ThrowsAsync<ServiceBusException>(() =>
            sender.CancelScheduledMessageAsync(first, ct));
        Assert.Equal(ServiceBusFailureReason.MessageNotFound, repeated.Reason);
        Assert.False(repeated.IsTransient);

        var repeatedBatch = await Assert.ThrowsAsync<ServiceBusException>(() =>
            sender.CancelScheduledMessagesAsync([second], ct));
        Assert.Equal(ServiceBusFailureReason.MessageNotFound, repeatedBatch.Reason);
        Assert.False(repeatedBatch.IsTransient);
    }

    private static async Task CreateSubscriptionAsync(QueueMetadataStore store, CancellationToken ct)
    {
        var entities = new EntityManager(store);
        var topic = await entities.CreateAsync(new CreateEntity(new EntityTarget(EntityKind.Topic, "events")), ct);
        await entities.CreateAsync(new CreateEntity(
            new EntityTarget(EntityKind.Subscription, "all", "events"),
            ParentVersion: topic.Version), ct);
    }

    private static async Task<List<RuleProperties>> GetRulesAsync(
        ServiceBusRuleManager rules,
        CancellationToken ct)
    {
        var listed = new List<RuleProperties>();
        await foreach (RuleProperties rule in rules.GetRulesAsync(ct))
        {
            listed.Add(rule);
        }

        return listed;
    }

    private static ServiceBusClient CreateClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
