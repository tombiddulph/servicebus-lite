using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using Xunit;
using AdminSqlRuleFilter = Azure.Messaging.ServiceBus.Administration.SqlRuleFilter;

namespace ServiceBusLite.Conformance.Administration;

public sealed class SubscriptionRuleAdministrationTests
{
    private static async Task AssertDisabled(Func<Task> operation)
    {
        var error = await Assert.ThrowsAsync<ServiceBusException>(operation);
        Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, error.Reason);
    }

    [Fact]
    public async Task Disabled_subscription_and_original_delivery_survive_sqlite_reopen()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-suspended-");
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;
            long sequence = 0;
            foreach (var reopen in new[] { false, true })
            {
                using var store = new QueueMetadataStore(Path.Combine(directory.FullName, "broker.db"));
                using var host = StartAmqpHost(store, out var port);
                await using var http = await QueueAdministrationServer.StartAsync(store, ct);
                var admin = CreateAdminClient(http.Port);
                await using var client = CreateClient(port);
                await using var receiver = client.CreateReceiver("events", "west");
                if (!reopen)
                {
                    await admin.CreateTopicAsync("events", ct);
                    var created = (await admin.CreateSubscriptionAsync("events", "west", ct)).Value;
                    await using var sender = client.CreateSender("events");
                    await sender.SendMessageAsync(new ServiceBusMessage("original"), ct);
                    sequence = (await receiver.PeekMessageAsync(cancellationToken: ct)).SequenceNumber;
                    created.Status = EntityStatus.ReceiveDisabled;
                    await admin.UpdateSubscriptionAsync(created, ct);
                    continue;
                }

                var saved = (await admin.GetSubscriptionAsync("events", "west", ct)).Value;
                Assert.Equal(EntityStatus.ReceiveDisabled, saved.Status);
                await AssertDisabled(() => receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2), ct));
                saved.Status = EntityStatus.Active;
                await admin.UpdateSubscriptionAsync(saved, ct);
                var delivery = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3), ct);
                Assert.NotNull(delivery);
                Assert.Equal(sequence, delivery.SequenceNumber);
                Assert.Equal("original", delivery.Body.ToString());
                await receiver.CompleteMessageAsync(delivery, ct);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Directional_queue_status_protects_new_and_existing_links_schedules_and_deferred_messages()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        using var store = new QueueMetadataStore();
        using var host = StartAmqpHost(store, out var port);
        await using var http = await QueueAdministrationServer.StartAsync(store, ct);
        var admin = CreateAdminClient(http.Port);
        await using var client = CreateClient(port);
        var settings = (await admin.CreateQueueAsync("orders", ct)).Value;
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("first"), ct);
        var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3), ct);
        Assert.NotNull(locked);
        var due = DateTimeOffset.UtcNow.AddMinutes(10);
        var scheduled = await sender.ScheduleMessageAsync(new ServiceBusMessage("later"), due, ct);

        settings.Status = EntityStatus.ReceiveDisabled;
        await admin.UpdateQueueAsync(settings, ct);
        await receiver.DeferMessageAsync(locked, cancellationToken: ct);
        await sender.SendMessageAsync(new ServiceBusMessage("second"), ct);
        await AssertDisabled(() => receiver.ReceiveDeferredMessageAsync(locked.SequenceNumber, ct));
        await AssertDisabled(() => receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2), ct));
        await using var another = client.CreateReceiver("orders");
        await AssertDisabled(() => another.ReceiveMessageAsync(TimeSpan.FromSeconds(2), ct));

        settings.Status = EntityStatus.SendDisabled;
        await admin.UpdateQueueAsync(settings, ct);
        await AssertDisabled(() => sender.SendMessageAsync(new ServiceBusMessage("blocked"), ct));
        await AssertDisabled(() => sender.ScheduleMessageAsync(new ServiceBusMessage("blocked"), due, ct));
        await AssertDisabled(() => sender.CancelScheduledMessageAsync(scheduled, ct));
        var deferred = await receiver.ReceiveDeferredMessageAsync(locked.SequenceNumber, ct);
        Assert.NotNull(deferred);
        await receiver.CompleteMessageAsync(deferred, ct);
        var next = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3), ct);
        Assert.Equal("second", next?.Body.ToString());
        await receiver.CompleteMessageAsync(next!, ct);
        settings.Status = EntityStatus.Active;
        await admin.UpdateQueueAsync(settings, ct);
        await sender.CancelScheduledMessageAsync(scheduled, ct);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Populated_subscription_preserves_waiting_message_across_delivery_setting_changes(bool durable)
    {
        var directory = durable ? Directory.CreateTempSubdirectory("subscription-settings-") : null;
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;
            using var store = new QueueMetadataStore(directory is null ? null : Path.Combine(directory.FullName, "broker.db"));
            using var host = StartAmqpHost(store, out var port);
            await using var http = await QueueAdministrationServer.StartAsync(store, ct);
            var admin = CreateAdminClient(http.Port);
            await using var client = CreateClient(port);
            await admin.CreateTopicAsync("events", ct);
            var settings = (await admin.CreateSubscriptionAsync("events", "west", ct)).Value;
            await admin.CreateSubscriptionAsync("events", "east", ct);
            await using var sibling = client.CreateReceiver("events", "east");
            await using var sender = client.CreateSender("events");
            await using var receiver = client.CreateReceiver("events", "west");
            await sender.SendMessageAsync(new ServiceBusMessage("waiting") { MessageId = "original" }, ct);
            var original = await receiver.PeekMessageAsync(cancellationToken: ct);
            Assert.NotNull(original);

            settings.Status = EntityStatus.Disabled;
            await admin.UpdateSubscriptionAsync(settings, ct);
            Assert.Equal(EntityStatus.Disabled, (await admin.GetSubscriptionAsync("events", "west", ct)).Value.Status);
            await AssertDisabled(() => receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2), ct));
            await sender.SendMessageAsync(new ServiceBusMessage("during"), ct);
            var topic = (await admin.GetTopicAsync("events", ct)).Value;
            topic.Status = EntityStatus.Disabled;
            await admin.UpdateTopicAsync(topic, ct);
            await AssertDisabled(() => sender.SendMessageAsync(new ServiceBusMessage("blocked"), ct));
            foreach (var body in new[] { "waiting", "during" })
            {
                var copy = await sibling.ReceiveMessageAsync(TimeSpan.FromSeconds(3), ct);
                Assert.Equal(body, copy?.Body.ToString());
                await sibling.CompleteMessageAsync(copy!, ct);
            }
            settings.Status = EntityStatus.Active;
            await admin.UpdateSubscriptionAsync(settings, ct);
            Assert.Equal(original.SequenceNumber, (await receiver.PeekMessageAsync(original.SequenceNumber, ct))?.SequenceNumber);

            settings.MaxDeliveryCount = 5;
            foreach (var seconds in new[] { 30, 90 })
            {
                settings.LockDuration = TimeSpan.FromSeconds(seconds);
                await admin.UpdateSubscriptionAsync(settings, ct);
                var saved = (await admin.GetSubscriptionAsync("events", "west", ct)).Value;
                Assert.Equal(settings.LockDuration, saved.LockDuration);
                Assert.Equal(5, saved.MaxDeliveryCount);
                var peeked = await receiver.PeekMessageAsync(original.SequenceNumber, ct);
                Assert.Equal(original.SequenceNumber, peeked?.SequenceNumber);
            }

            var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(received);
            Assert.Equal("original", received.MessageId);
            Assert.Equal(original.SequenceNumber, received.SequenceNumber);
            Assert.Equal(1, received.DeliveryCount);
            await receiver.CompleteMessageAsync(received, ct);
            var accumulated = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3), ct);
            Assert.Equal("during", accumulated?.Body.ToString());
            await receiver.CompleteMessageAsync(accumulated!, ct);
        }
        finally
        {
            directory?.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Admin_topic_subscription_and_rule_crud_updates_live_routing_without_replacing_queues()
    {
        using var store = new QueueMetadataStore();
        using var host = StartAmqpHost(store, out int amqpPort);
        await using var http = await QueueAdministrationServer.StartAsync(store);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        CancellationToken ct = timeout.Token;
        var admin = CreateAdminClient(http.Port);
        await using var client = CreateClient(amqpPort);
        string topicName = $"sub-admin-{Guid.NewGuid():N}";
        const string subscriptionName = "workers";

        await admin.CreateTopicAsync(new CreateTopicOptions(topicName), ct);
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topicName, subscriptionName)
        {
            MaxDeliveryCount = 4,
            LockDuration = TimeSpan.FromSeconds(30)
        }, ct);

        var subscription = (await admin.GetSubscriptionAsync(topicName, subscriptionName, ct)).Value;
        Assert.Equal(4, subscription.MaxDeliveryCount);
        var listedSubscriptions = new List<SubscriptionProperties>();
        await foreach (var item in admin.GetSubscriptionsAsync(topicName, ct))
        {
            listedSubscriptions.Add(item);
        }

        Assert.Contains(listedSubscriptions, item => item.SubscriptionName == subscriptionName);

        subscription.MaxDeliveryCount = 6;
        await admin.UpdateSubscriptionAsync(subscription, ct);
        Assert.Equal(6, (await admin.GetSubscriptionAsync(topicName, subscriptionName, ct)).Value.MaxDeliveryCount);

        await using var sender = client.CreateSender(topicName);
        await using var receiver = client.CreateReceiver(topicName, subscriptionName);
        await sender.SendMessageAsync(MessageWithPriority(1), ct);

        await admin.DeleteRuleAsync(topicName, subscriptionName, RuleProperties.DefaultRuleName, ct);
        await sender.SendMessageAsync(MessageWithPriority(1), ct);
        var preexisting = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(preexisting);
        await receiver.CompleteMessageAsync(preexisting, ct);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));

        await admin.CreateRuleAsync(topicName, subscriptionName, new CreateRuleOptions(
            "priority",
            new AdminSqlRuleFilter("user.Priority >= 2"))
        {
            Action = new SqlRuleAction("SET user.Route = 'high'")
        }, ct);
        var listedRules = new List<RuleProperties>();
        await foreach (var item in admin.GetRulesAsync(topicName, subscriptionName, ct))
        {
            listedRules.Add(item);
        }

        Assert.Equal("priority", Assert.Single(listedRules).Name);
        Assert.Equal("user.Priority >= 2", Assert.IsType<AdminSqlRuleFilter>(
            (await admin.GetRuleAsync(topicName, subscriptionName, "priority", ct)).Value.Filter).SqlExpression);

        var correlation = new Azure.Messaging.ServiceBus.Administration.CorrelationRuleFilter
        {
            CorrelationId = "corr-1",
            Subject = "notice"
        };
        correlation.ApplicationProperties["region"] = "west";
        await admin.CreateRuleAsync(topicName, subscriptionName, new CreateRuleOptions("notice", correlation), ct);
        var storedCorrelation = Assert.IsType<Azure.Messaging.ServiceBus.Administration.CorrelationRuleFilter>(
            (await admin.GetRuleAsync(topicName, subscriptionName, "notice", ct)).Value.Filter);
        Assert.Equal("corr-1", storedCorrelation.CorrelationId);
        Assert.Equal("west", storedCorrelation.ApplicationProperties["region"]);
        await admin.DeleteRuleAsync(topicName, subscriptionName, "notice", ct);

        await sender.SendMessageAsync(MessageWithPriority(2), ct);
        var changed = (await admin.GetRuleAsync(topicName, subscriptionName, "priority", ct)).Value;
        changed.Filter = new AdminSqlRuleFilter("user.Priority >= 3");
        changed.Action = new SqlRuleAction("SET user.Route = 'high'");
        await admin.UpdateRuleAsync(topicName, subscriptionName, changed, ct);

        var queuedBeforeRuleUpdate = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(queuedBeforeRuleUpdate);
        Assert.Equal("high", queuedBeforeRuleUpdate.ApplicationProperties["Route"]);
        await receiver.CompleteMessageAsync(queuedBeforeRuleUpdate, ct);

        await sender.SendMessageAsync(MessageWithPriority(2), ct);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
        await sender.SendMessageAsync(MessageWithPriority(3), ct);
        var matched = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(matched);
        Assert.Equal("high", matched.ApplicationProperties["Route"]);
        await receiver.CompleteMessageAsync(matched, ct);

        await admin.DeleteRuleAsync(topicName, subscriptionName, "priority", ct);
        Assert.Empty(await ToListAsync(admin.GetRulesAsync(topicName, subscriptionName, ct)));
        await sender.SendMessageAsync(MessageWithPriority(3), ct);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));

        await admin.CreateRuleAsync(topicName, subscriptionName, new CreateRuleOptions(
            "cleanup",
            new AdminSqlRuleFilter("user.Priority >= 0")), ct);
        await sender.SendMessageAsync(MessageWithPriority(3), ct);
        await admin.DeleteSubscriptionAsync(topicName, subscriptionName, ct);
        Assert.False((await admin.SubscriptionExistsAsync(topicName, subscriptionName, ct)).Value);
        Assert.Empty(await ToListAsync(admin.GetSubscriptionsAsync(topicName, ct)));

        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topicName, subscriptionName), ct);
        await using var replacementReceiver = client.CreateReceiver(topicName, subscriptionName);
        Assert.Null(await replacementReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(500), ct));
    }

    [Fact]
    public async Task Sql_rule_with_quoted_identifiers_escaped_like_and_sequential_action_round_trips_over_atom_and_routes()
    {
        using var store = new QueueMetadataStore();
        using var host = StartAmqpHost(store, out int amqpPort);
        await using var http = await QueueAdministrationServer.StartAsync(store);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        CancellationToken ct = timeout.Token;
        var admin = CreateAdminClient(http.Port);
        await using var client = CreateClient(amqpPort);
        string topicName = $"sub-sql-rule-{Guid.NewGuid():N}";
        const string subscriptionName = "workers";
        const string ruleName = "escalate";
        // The SDK drops an empty ContentType on the wire, so the case-insensitive sys.contenttype
        // lookup is matched with IS NULL (the broker sees no content-type field at all).
        const string filter = """
            "Contoso ""&"" Northwind" = 'partner' AND user.[HR-EmployeeID] = 'E-42' AND sys.label = 'urgent' AND sys.partitionkey = 'pk-1' AND sys.contenttype IS NULL AND delta <= -5 AND user.percent LIKE '%!%%' ESCAPE '!'
            """;
        const string action = """
            SET [x-route] = 'handled'; SET "x-copy" = [x-route]; SET delta = -10
            """;

        await admin.CreateTopicAsync(new CreateTopicOptions(topicName), ct);
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topicName, subscriptionName), ct);
        await admin.DeleteRuleAsync(topicName, subscriptionName, RuleProperties.DefaultRuleName, ct);
        await admin.CreateRuleAsync(topicName, subscriptionName, new CreateRuleOptions(
            ruleName, new AdminSqlRuleFilter(filter))
        {
            Action = new SqlRuleAction(action)
        }, ct);

        var stored = (await admin.GetRuleAsync(topicName, subscriptionName, ruleName, ct)).Value;
        Assert.Equal(filter, Assert.IsType<AdminSqlRuleFilter>(stored.Filter).SqlExpression);
        Assert.Equal(action, Assert.IsType<SqlRuleAction>(stored.Action).SqlExpression);

        await using var sender = client.CreateSender(topicName);
        await using var receiver = client.CreateReceiver(topicName, subscriptionName);
        await sender.SendMessageAsync(NonMatchingSqlRuleMessage(), ct);
        await sender.SendMessageAsync(MatchingSqlRuleMessage(), ct);

        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);
        Assert.Equal("match", received.Body.ToString());
        Assert.Equal(-10L, received.ApplicationProperties["Delta"]);
        Assert.False(received.ApplicationProperties.ContainsKey("delta"));
        Assert.Equal("handled", received.ApplicationProperties["x-route"]);
        Assert.Equal("handled", received.ApplicationProperties["x-copy"]);
        await receiver.CompleteMessageAsync(received, ct);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(500), ct));
    }

    [Fact]
    public async Task Configured_topics_and_subscriptions_are_read_only_to_the_admin_api()
    {
        var config = Broker.Configuration.ConfigJsonParser.Parse(
            await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json")));
        using var store = new QueueMetadataStore();
        store.SeedQueues(config, _ => throw new InvalidOperationException("The sample config must seed cleanly."));
        using var host = StartAmqpHost(store, out int amqpPort);
        await using var http = await QueueAdministrationServer.StartAsync(store);
        var admin = CreateAdminClient(http.Port);

        var subscriptions = await ToListAsync(admin.GetSubscriptionsAsync("events"));
        Assert.Contains(subscriptions, subscription => subscription.SubscriptionName == "all");
        await Assert.ThrowsAsync<ServiceBusException>(() =>
            admin.DeleteSubscriptionAsync("events", "all"));
        await Assert.ThrowsAsync<ServiceBusException>(() =>
            admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("events", "new-subscription")));
    }

    [Fact]
    public async Task Admin_topic_subscription_and_rules_survive_restart_with_durable_messages()
    {
        var directory = Directory.CreateTempSubdirectory("servicebus-lite-topics-").FullName;
        var databasePath = Path.Combine(directory, "metadata.db");
        const string topicName = "persistent-topic";
        const string subscriptionName = "persistent-subscription";
        try
        {
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                using var store = new QueueMetadataStore(databasePath);
                using var host = StartAmqpHost(store, out int port);
                await using var http = await QueueAdministrationServer.StartAsync(store);
                var admin = CreateAdminClient(http.Port);
                await using var client = CreateClient(port);

                await admin.CreateTopicAsync(new CreateTopicOptions(topicName), timeout.Token);
                var topic = (await admin.GetTopicAsync(topicName, timeout.Token)).Value;
                topic.DefaultMessageTimeToLive = TimeSpan.FromHours(2);
                await admin.UpdateTopicAsync(topic, timeout.Token);
                await admin.CreateSubscriptionAsync(
                    new CreateSubscriptionOptions(topicName, subscriptionName), timeout.Token);
                await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topicName, "no-rules"),
                    new CreateRuleOptions(RuleProperties.DefaultRuleName, new FalseRuleFilter()), timeout.Token);
                Assert.IsType<FalseRuleFilter>((await admin.GetRuleAsync(
                    topicName, "no-rules", RuleProperties.DefaultRuleName, timeout.Token)).Value.Filter);
                await admin.DeleteRuleAsync(topicName, "no-rules", RuleProperties.DefaultRuleName, timeout.Token);
                await admin.DeleteRuleAsync(topicName, subscriptionName, RuleProperties.DefaultRuleName, timeout.Token);
                await admin.CreateRuleAsync(topicName, subscriptionName, new CreateRuleOptions(
                    "priority",
                    new AdminSqlRuleFilter("user.Priority >= 3"))
                {
                    Action = new SqlRuleAction("SET user.Route = 'persisted'")
                }, timeout.Token);
                var correlationFilter = new Azure.Messaging.ServiceBus.Administration.CorrelationRuleFilter
                {
                    CorrelationId = "restart-correlation",
                    Subject = "restart"
                };
                correlationFilter.ApplicationProperties["region"] = "west";
                await admin.CreateRuleAsync(topicName, subscriptionName,
                    new CreateRuleOptions("correlation", correlationFilter), timeout.Token);
                var rule = (await admin.GetRuleAsync(topicName, subscriptionName, "priority", timeout.Token)).Value;
                rule.Filter = new AdminSqlRuleFilter("user.Priority >= 2");
                await admin.UpdateRuleAsync(topicName, subscriptionName, rule, timeout.Token);

                var subscription = (await admin.GetSubscriptionAsync(topicName, subscriptionName, timeout.Token)).Value;
                subscription.MaxDeliveryCount = 8;
                await admin.UpdateSubscriptionAsync(subscription, timeout.Token);

                await using var sender = client.CreateSender(topicName);
                await using var receiver = client.CreateReceiver(topicName, subscriptionName);
                await sender.SendMessageAsync(MessageWithPriority(3, "to-dead-letter"), timeout.Token);
                await sender.SendMessageAsync(MessageWithPriority(4, "queued-before-restart"), timeout.Token);
                var deadLettered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                Assert.NotNull(deadLettered);
                await receiver.DeadLetterMessageAsync(deadLettered, "persisted", cancellationToken: timeout.Token);
                await sender.ScheduleMessageAsync(MessageWithPriority(2, "scheduled-before-restart"),
                    DateTimeOffset.UtcNow.AddSeconds(4), timeout.Token);
            }

            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                using var store = new QueueMetadataStore(databasePath);
                using var host = StartAmqpHost(store, out int port);
                await using var http = await QueueAdministrationServer.StartAsync(store);
                var admin = CreateAdminClient(http.Port);
                await using var client = CreateClient(port);

                Assert.True((await admin.TopicExistsAsync(topicName, timeout.Token)).Value);
                Assert.Equal(TimeSpan.FromHours(2),
                    (await admin.GetTopicAsync(topicName, timeout.Token)).Value.DefaultMessageTimeToLive);
                var subscription = (await admin.GetSubscriptionAsync(topicName, subscriptionName, timeout.Token)).Value;
                Assert.Equal(8, subscription.MaxDeliveryCount);
                Assert.Empty(await ToListAsync(admin.GetRulesAsync(topicName, "no-rules", timeout.Token)));
                var rules = await ToListAsync(admin.GetRulesAsync(topicName, subscriptionName, timeout.Token));
                Assert.Equal(["priority", "correlation"], rules.Select(rule => rule.Name));
                Assert.Equal("user.Priority >= 2", Assert.IsType<AdminSqlRuleFilter>(
                    Assert.Single(rules, rule => rule.Name == "priority").Filter).SqlExpression);
                var correlation = Assert.IsType<Azure.Messaging.ServiceBus.Administration.CorrelationRuleFilter>(
                    Assert.Single(rules, rule => rule.Name == "correlation").Filter);
                Assert.Equal("restart-correlation", correlation.CorrelationId);
                Assert.Equal("west", correlation.ApplicationProperties["region"]);

                await using var receiver = client.CreateReceiver(topicName, subscriptionName);
                await using var deadLetters = client.CreateReceiver(topicName, subscriptionName,
                    new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
                var queued = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                Assert.NotNull(queued);
                Assert.Equal("queued-before-restart", queued.Body.ToString());
                Assert.Equal("persisted", queued.ApplicationProperties["Route"]);
                await receiver.CompleteMessageAsync(queued, timeout.Token);

                var deadLettered = await deadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                Assert.NotNull(deadLettered);
                Assert.Equal("to-dead-letter", deadLettered.Body.ToString());
                Assert.Equal("persisted", deadLettered.ApplicationProperties["Route"]);
                await deadLetters.CompleteMessageAsync(deadLettered, timeout.Token);

                var scheduled = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(8), timeout.Token);
                Assert.NotNull(scheduled);
                Assert.Equal("scheduled-before-restart", scheduled.Body.ToString());
                Assert.Equal("persisted", scheduled.ApplicationProperties["Route"]);
                await receiver.CompleteMessageAsync(scheduled, timeout.Token);

                await using var sender = client.CreateSender(topicName);
                await sender.SendMessageAsync(MessageWithPriority(1), timeout.Token);
                Assert.Null(await receiver.PeekMessageAsync(cancellationToken: timeout.Token));
                await sender.SendMessageAsync(MessageWithPriority(2), timeout.Token);
                var newlyRouted = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                Assert.NotNull(newlyRouted);
                Assert.Equal("persisted", newlyRouted.ApplicationProperties["Route"]);
                await receiver.CompleteMessageAsync(newlyRouted, timeout.Token);
                await using var noRules = client.CreateReceiver(topicName, "no-rules");
                Assert.Null(await noRules.ReceiveMessageAsync(TimeSpan.FromMilliseconds(500), timeout.Token));
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public async Task Deleting_admin_subscription_or_topic_clears_durable_main_and_dead_letter_rows()
    {
        var directory = Directory.CreateTempSubdirectory("servicebus-lite-topics-").FullName;
        var databasePath = Path.Combine(directory, "metadata.db");
        const string topicName = "deleted-topic";
        const string subscriptionName = "deleted-subscription";
        var subscriptionQueue = $"{topicName}/Subscriptions/{subscriptionName}";
        var scheduledQueue = $"{topicName}/$scheduled";
        try
        {
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                using var store = new QueueMetadataStore(databasePath);
                using var host = StartAmqpHost(store, out int port);
                await using var http = await QueueAdministrationServer.StartAsync(store);
                var admin = CreateAdminClient(http.Port);
                await using var client = CreateClient(port);
                await admin.CreateTopicAsync(new CreateTopicOptions(topicName), timeout.Token);
                await admin.CreateSubscriptionAsync(
                    new CreateSubscriptionOptions(topicName, subscriptionName), timeout.Token);
                await using var sender = client.CreateSender(topicName);
                await using var receiver = client.CreateReceiver(topicName, subscriptionName);
                await sender.SendMessageAsync(new ServiceBusMessage("dead-letter-row"), timeout.Token);
                await sender.SendMessageAsync(new ServiceBusMessage("active-row"), timeout.Token);
                var deadLettered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                Assert.NotNull(deadLettered);
                await receiver.DeadLetterMessageAsync(deadLettered, "deleted", cancellationToken: timeout.Token);

                var concurrentSends = Enumerable.Range(0, 12).Select(index =>
                    sender.SendMessageAsync(new ServiceBusMessage($"concurrent-{index}"), timeout.Token));
                await Task.WhenAll(Task.WhenAll(concurrentSends),
                    admin.DeleteSubscriptionAsync(topicName, subscriptionName, timeout.Token));
                Assert.Equal(0L, CountStoredQueueRows(databasePath, subscriptionQueue));
                await admin.CreateSubscriptionAsync(
                    new CreateSubscriptionOptions(topicName, subscriptionName), timeout.Token);
            }

            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                using var store = new QueueMetadataStore(databasePath);
                using var host = StartAmqpHost(store, out int port);
                await using var http = await QueueAdministrationServer.StartAsync(store);
                var admin = CreateAdminClient(http.Port);
                await using var client = CreateClient(port);
                Assert.True((await admin.SubscriptionExistsAsync(topicName, subscriptionName, timeout.Token)).Value);
                await using var receiver = client.CreateReceiver(topicName, subscriptionName);
                await using var deadLetters = client.CreateReceiver(topicName, subscriptionName,
                    new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
                Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(500), timeout.Token));
                Assert.Null(await deadLetters.ReceiveMessageAsync(TimeSpan.FromMilliseconds(500), timeout.Token));

                await using var sender = client.CreateSender(topicName);
                await sender.SendMessageAsync(new ServiceBusMessage("delete-topic-main"), timeout.Token);
                await sender.SendMessageAsync(new ServiceBusMessage("delete-topic-active"), timeout.Token);
                var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                Assert.NotNull(message);
                await receiver.DeadLetterMessageAsync(message, "delete-topic", cancellationToken: timeout.Token);
                await sender.ScheduleMessageAsync(new ServiceBusMessage("delete-topic-scheduled"),
                    DateTimeOffset.UtcNow.AddHours(1), timeout.Token);

                using var connection = OpenDatabase(databasePath);
                using var failDelete = connection.CreateCommand();
                failDelete.CommandText = """
                    CREATE TRIGGER fail_topic_delete BEFORE DELETE ON admin_topic_metadata
                    BEGIN SELECT RAISE(ABORT, 'injected delete failure'); END;
                    """;
                failDelete.ExecuteNonQuery();
                long rowsBeforeDelete = CountStoredQueueRows(databasePath, subscriptionQueue);
                Assert.Equal(2L, CountStoredQueueRows(databasePath, scheduledQueue));
                await Assert.ThrowsAsync<ServiceBusException>(() => admin.DeleteTopicAsync(topicName, timeout.Token));
                Assert.True((await admin.SubscriptionExistsAsync(topicName, subscriptionName, timeout.Token)).Value);
                Assert.Equal(rowsBeforeDelete, CountStoredQueueRows(databasePath, subscriptionQueue));
                Assert.Equal(2L, CountStoredQueueRows(databasePath, scheduledQueue));
                await sender.SendMessageAsync(new ServiceBusMessage("after-failed-delete"), timeout.Token);
                var retained = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                Assert.NotNull(retained);
                Assert.Equal("delete-topic-active", retained.Body.ToString());
                await receiver.CompleteMessageAsync(retained, timeout.Token);
                failDelete.CommandText = "DROP TRIGGER fail_topic_delete;";
                failDelete.ExecuteNonQuery();

                await admin.DeleteTopicAsync(topicName, timeout.Token);
                Assert.Equal(0L, CountStoredQueueRows(databasePath, subscriptionQueue));
                Assert.Equal(0L, CountStoredQueueRows(databasePath, scheduledQueue));
                // Deletion detaches active links; a racing send can observe the detach first.
                await Assert.ThrowsAsync<ServiceBusException>(() =>
                    sender.SendMessageAsync(new ServiceBusMessage("stale-publisher"), timeout.Token));
                await using var freshSender = client.CreateSender(topicName);
                var deleted = await Assert.ThrowsAsync<ServiceBusException>(() =>
                    freshSender.SendMessageAsync(new ServiceBusMessage("missing-publisher"), timeout.Token));
                Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, deleted.Reason);
            }

            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                using var store = new QueueMetadataStore(databasePath);
                using var host = StartAmqpHost(store, out int port);
                await using var http = await QueueAdministrationServer.StartAsync(store);
                var admin = CreateAdminClient(http.Port);
                await using var client = CreateClient(port);
                Assert.False((await admin.TopicExistsAsync(topicName, timeout.Token)).Value);
                await admin.CreateTopicAsync(new CreateTopicOptions(topicName), timeout.Token);
                await admin.CreateSubscriptionAsync(
                    new CreateSubscriptionOptions(topicName, subscriptionName), timeout.Token);
                await using var receiver = client.CreateReceiver(topicName, subscriptionName);
                await using var deadLetters = client.CreateReceiver(topicName, subscriptionName,
                    new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
                Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(500), timeout.Token));
                Assert.Null(await deadLetters.ReceiveMessageAsync(TimeSpan.FromMilliseconds(500), timeout.Token));
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static long CountStoredQueueRows(string databasePath, string queueName)
    {
        using var connection = OpenDatabase(databasePath);
        using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT (SELECT COUNT(*) FROM queue_messages WHERE queue_name IN ($queue, $dlq))
                 + (SELECT COUNT(*) FROM queue_sequences WHERE queue_name IN ($queue, $dlq));
            """;
        var queueKey = queueName.ToUpperInvariant();
        command.Parameters.AddWithValue("$queue", queueKey);
        command.Parameters.AddWithValue("$dlq", queueKey + "/$DEADLETTERQUEUE");
        return (long)command.ExecuteScalar()!;
    }

    private static SqliteConnection OpenDatabase(string databasePath)
    {
        var connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = databasePath,
            Pooling = false
        }.ToString());
        connection.Open();
        return connection;
    }

    private static ServiceBusMessage MessageWithPriority(int priority)
        => MessageWithPriority(priority, $"priority-{priority}");

    private static ServiceBusMessage MessageWithPriority(int priority, string body)
    {
        var message = new ServiceBusMessage(body);
        message.ApplicationProperties["Priority"] = priority;
        return message;
    }

    private static ServiceBusMessage MatchingSqlRuleMessage()
    {
        var message = SqlRuleMessage("match");
        message.ApplicationProperties["percent"] = "100%";
        return message;
    }

    private static ServiceBusMessage NonMatchingSqlRuleMessage()
    {
        var message = SqlRuleMessage("no-match");
        message.ApplicationProperties["percent"] = 100;
        return message;
    }

    private static ServiceBusMessage SqlRuleMessage(string body)
    {
        var message = new ServiceBusMessage(body)
        {
            Subject = "urgent",
            PartitionKey = "pk-1",
            ContentType = ""
        };
        message.ApplicationProperties["Contoso \"&\" Northwind"] = "partner";
        message.ApplicationProperties["HR-EmployeeID"] = "E-42";
        message.ApplicationProperties["Delta"] = -7;
        return message;
    }

    private static async Task<List<T>> ToListAsync<T>(IAsyncEnumerable<T> items)
    {
        var result = new List<T>();
        await foreach (var item in items)
        {
            result.Add(item);
        }

        return result;
    }

    private static ServiceBusAdministrationClient CreateAdminClient(int port) => new(
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusAdministrationClientOptions
        {
            Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
        });

    private static ServiceBusClient CreateClient(int port) => new(
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusClientOptions
        {
            RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(30) }
        });

    private static AmqpHost StartAmqpHost(QueueMetadataStore store, out int port)
    {
        for (var attempt = 0; ; attempt++)
        {
            port = GetFreeLoopbackPort();
            var host = new AmqpHost(port, store);
            try
            {
                host.Start();
                return host;
            }
            catch (Exception ex) when (attempt < 9 &&
                ex.GetBaseException() is SocketException { SocketErrorCode: SocketError.AddressAlreadyInUse })
            {
                host.Dispose();
            }
            catch
            {
                host.Dispose();
                throw;
            }
        }
    }

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
