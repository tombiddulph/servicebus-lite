using Microsoft.Azure.Amqp;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class RoutingManagementTests
{
    private const string Description =
        """<TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><Status>Active</Status></TopicDescription>""";

    [Fact]
    public void Topic_metadata_events_manage_subscription_queues_rules_and_publisher_binding()
    {
        using var store = new QueueMetadataStore();
        var registry = new NativeEntityRegistry();
        var clock = new ManualTimeProvider(RoutingFixture.Origin);
        using var routing = new NativeRouting(store, registry, sharedStorage: null, timeProvider: clock);
        TopicConfiguration configuration = TopicWithSubscription("admin-events", "workers", "SET route = 'original'");
        var metadata = new TopicMetadata("admin-events", Description, configuration, IsConfigurationOwned: false);

        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(metadata));

        Assert.True(routing.TryGetTopic("admin-events", out NativeTopicRuntime runtime));
        Assert.True(registry.TryGet("admin-events", out NativeEntityBinding topicBinding));
        Assert.True(topicBinding.AllowSend);
        Assert.True(topicBinding.CanSend);
        Assert.False(topicBinding.CanReceive);
        Assert.Same(runtime.Scheduled, topicBinding.RootQueue);
        Assert.True(routing.IsTopicBinding(topicBinding, out NativeTopicRuntime matched));
        Assert.Same(runtime, matched);
        Assert.True(registry.TryGet("admin-events/Subscriptions/workers", out NativeEntityBinding subscriptionBinding));
        Assert.False(subscriptionBinding.AllowSend);
        Assert.False(subscriptionBinding.CanSend);
        Assert.True(subscriptionBinding.CanReceive);

        MessageQueue workers = runtime.Subscriptions["workers"];
        routing.Publish("admin-events", RoutingMessages.Encode(messageId: "one", applicationProperties:
            new Dictionary<string, object?> { ["value"] = 1 }));
        ReceivedMessage first = Assert.Single(RoutingMessages.Receive(workers, 1));
        Assert.Equal("original", first.UserProperties["route"]);

        RuleConfiguration updated = new(
            "all",
            new SqlRuleFilter("1=1"),
            "SET route = 'updated'");
        Assert.Equal(
            TopicMutationResult.Success,
            store.TryUpdateRule("admin-events", "workers", updated));
        Assert.True(routing.TryGetTopic("admin-events", out NativeTopicRuntime updatedRuntime));
        Assert.Same(runtime.Publisher, updatedRuntime.Publisher);
        Assert.Same(workers, updatedRuntime.Subscriptions["workers"]);
        routing.Publish("admin-events", RoutingMessages.Encode(messageId: "two"));
        ReceivedMessage second = Assert.Single(RoutingMessages.Receive(workers, 1));
        Assert.Equal("updated", second.UserProperties["route"]);

        Assert.Equal(
            TopicMutationResult.Success,
            store.TryAddSubscription("admin-events", new SubscriptionConfiguration(
                "extra",
                new SubscriptionProperties(
                    DeadLetteringOnMessageExpiration: false,
                    DefaultMessageTimeToLive: null,
                    LockDuration: null,
                    MaxDeliveryCount: null,
                    RequiresSession: false,
                    ForwardDeadLetteredMessagesTo: null,
                    ForwardTo: null),
                [],
                CreateDefaultRuleWhenEmpty: true)));
        Assert.True(registry.TryGet("admin-events/Subscriptions/extra", out _));
        updatedRuntime = routing.GetTopic("admin-events");
        routing.Publish("admin-events", RoutingMessages.Encode(messageId: "three"));
        Assert.Equal("updated", Assert.Single(RoutingMessages.Receive(workers, 1)).UserProperties["route"]);
        MessageQueue extra = updatedRuntime.Subscriptions["extra"];
        ReceivedMessage extraMessage = Assert.Single(RoutingMessages.Receive(extra, 1));
        Assert.Equal("three", extraMessage.MessageId);

        Assert.Equal(
            TopicMutationResult.Success,
            store.TryRemoveSubscription("admin-events", "workers"));
        Assert.False(registry.TryGet("admin-events/Subscriptions/workers", out _));
        Assert.False(routing.GetTopic("admin-events").Subscriptions.ContainsKey("workers"));
        routing.Publish("admin-events", RoutingMessages.Encode(messageId: "four"));
        Assert.Single(RoutingMessages.Receive(extra, 1));

        Assert.Equal(TopicMutationResult.Success, store.TryRemoveTopic("admin-events"));
        Assert.False(routing.TryGetTopic("admin-events", out _));
        Assert.False(registry.TryGet("admin-events", out _));
        Assert.False(registry.TryGet("admin-events/Subscriptions/extra", out _));
        AmqpException missing = Assert.Throws<AmqpException>(() =>
            routing.Publish("admin-events", RoutingMessages.Encode()));
        Assert.Equal(AmqpErrorCode.NotFound, missing.Error.Condition);
    }

    [Fact]
    public void Topic_updates_apply_status_ttl_and_roll_back_invalid_rule_changes()
    {
        using var store = new QueueMetadataStore();
        var registry = new NativeEntityRegistry();
        var clock = new ManualTimeProvider(RoutingFixture.Origin);
        using var routing = new NativeRouting(store, registry, sharedStorage: null, timeProvider: clock);
        TopicConfiguration configuration = TopicWithSubscription("updates", "sub", "SET route = 'v1'");
        var metadata = new TopicMetadata("updates", Description, configuration, IsConfigurationOwned: false);
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(metadata));

        TopicConfiguration disabled = configuration with
        {
            Properties = configuration.Properties with
            {
                Status = MessagingStatus.SendDisabled,
                DefaultMessageTimeToLive = TimeSpan.FromSeconds(30)
            }
        };
        Assert.Equal(
            TopicMutationResult.Success,
            store.TryUpdateTopic(new TopicMetadata("updates", Description, disabled, IsConfigurationOwned: false)));
        NativeTopicRuntime runtime = routing.GetTopic("updates");
        Assert.Equal(TimeSpan.FromSeconds(30), runtime.Subscriptions["sub"].Options.DefaultTimeToLive);
        Assert.True(registry.TryGet("updates", out NativeEntityBinding binding));
        Assert.False(binding.CanSend);
        AmqpException disabledError = Assert.Throws<AmqpException>(() =>
            routing.Publish("updates", RoutingMessages.Encode()));
        Assert.Equal(NativeRouting.EntityDisabledCondition, disabledError.Error.Condition.ToString());
        Assert.Equal(
            TopicMutationResult.Success,
            store.TryUpdateTopic(new TopicMetadata("updates", Description, configuration, IsConfigurationOwned: false)));

        Assert.Throws<SqlParseException>(() =>
            store.TryUpdateRule("updates", "sub", new RuleConfiguration(
                "all",
                new SqlRuleFilter("invalid !!!"),
                "SET route = 'broken'")));
        routing.Publish("updates", RoutingMessages.Encode(messageId: "still-v1"));
        ReceivedMessage message = Assert.Single(RoutingMessages.Receive(runtime.Subscriptions["sub"], 1));
        Assert.Equal("v1", message.UserProperties["route"]);
    }

    private static TopicConfiguration TopicWithSubscription(string topic, string subscription, string action)
    {
        var subscriptionConfiguration = new SubscriptionConfiguration(
            subscription,
            new SubscriptionProperties(
                DeadLetteringOnMessageExpiration: false,
                DefaultMessageTimeToLive: null,
                LockDuration: null,
                MaxDeliveryCount: null,
                RequiresSession: false,
                ForwardDeadLetteredMessagesTo: null,
                ForwardTo: null),
            [
                new RuleConfiguration(
                    "all",
                    new SqlRuleFilter("1=1"),
                    action)
            ],
            CreateDefaultRuleWhenEmpty: true);
        return new TopicConfiguration(
            topic,
            new TopicProperties(
                DefaultMessageTimeToLive: null,
                DuplicateDetectionHistoryTimeWindow: null,
                RequiresDuplicateDetection: null),
            [subscriptionConfiguration]);
    }
}
