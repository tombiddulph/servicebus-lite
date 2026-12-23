using Amqp;
using Amqp.Framing;
using Amqp.Types;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transport;
using Xunit;
using AmqpMessage = Amqp.Message;

namespace ServiceBusLite.Conformance;

public sealed class TopicEndpointTests
{
    [Fact]
    public void Routes_wire_message_to_default_and_matching_rules_with_isolated_actions()
    {
        var configuration = ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"events","Subscriptions":[
              {"Name":"explicit","Rules":[
                {"Name":"notice","Properties":{"FilterType":"Correlation","CorrelationFilter":{"Label":"notice","Properties":{"Region":"east"}}}},
                {"Name":"important","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"user.Priority >= 2"},"Action":{"SqlExpression":"SET routed = 'yes'; SET copiedRegion = user.Region"}}}
              ]},
              {"Name":"default"}
            ]}]}]}}
            """);
        using var store = new QueueMetadataStore();
        store.SeedQueues(configuration, message => Assert.Fail(message));
        using var routing = new NativeRouting(store, new NativeEntityRegistry(), sharedStorage: null);
        var topic = routing.GetTopic("events");
        var explicitQueue = topic.Subscriptions["explicit"];
        var defaultQueue = topic.Subscriptions["default"];

        var body = new byte[] { 0, 1, 2, 255 };
        using var message = new AmqpMessage
        {
            BodySection = new Data { Binary = body },
            Properties = new Properties
            {
                Subject = "notice",
                ContentType = "application/octet-stream",
                CorrelationId = "corr-1",
                GroupId = "session-1",
                ReplyToGroupId = "reply-session-1"
            },
            ApplicationProperties = new ApplicationProperties()
        };
        message.Properties.SetMessageId("message-1");
        message.MessageAnnotations = new MessageAnnotations();
        message.MessageAnnotations.Map[new Symbol("x-opt-partition-key")] = "partition-1";
        message.ApplicationProperties["Region"] = "east";
        message.ApplicationProperties["Priority"] = 2;
        message.ApplicationProperties["binary"] = new byte[] { 3, 4 };
        routing.Publish("events", Encode(message));

        var explicitMessages = explicitQueue.Peek(2);
        Assert.Equal(2, explicitMessages.Count);
        Assert.Single(defaultQueue.Peek());

        var unmodified = explicitMessages[0];
        var acted = explicitMessages[1];
        var fallback = Assert.Single(defaultQueue.Peek());
        Assert.Equal("notice", unmodified.Subject);
        Assert.Equal("message-1", unmodified.MessageId);
        Assert.Equal("application/octet-stream", unmodified.ContentType);
        Assert.Equal("corr-1", unmodified.CorrelationId);
        Assert.Equal("partition-1", unmodified.PartitionKey);
        Assert.Equal("east", unmodified.UserProperties["Region"]);
        Assert.False(unmodified.UserProperties.ContainsKey("routed"));
        Assert.Equal("yes", acted.UserProperties["routed"]);
        Assert.Equal("east", acted.UserProperties["copiedRegion"]);
        Assert.False(fallback.UserProperties.ContainsKey("routed"));

        foreach (var routed in explicitMessages.Append(fallback))
        {
            using var decoded = AmqpMessage.Decode(new ByteBuffer(
                routed.Payload, 0, routed.Payload.Length, routed.Payload.Length));
            Assert.Equal(body, Assert.IsType<Data>(decoded.BodySection).Binary);
            Assert.Equal("notice", decoded.Properties.Subject);
            Assert.Equal("message-1", decoded.Properties.GetMessageId());
            Assert.Equal("partition-1",
                decoded.MessageAnnotations.Map[new Symbol("x-opt-partition-key")]);
            Assert.Equal(new byte[] { 3, 4 }, Assert.IsType<byte[]>(decoded.ApplicationProperties["binary"]));
        }

        ((byte[])acted.UserProperties["binary"]!)[0] = 9;
        Assert.Equal(new byte[] { 3, 4 }, unmodified.UserProperties["binary"]);
        Assert.Equal(new byte[] { 3, 4 }, fallback.UserProperties["binary"]);
    }

    [Fact]
    public void Standalone_topic_deduplicates_message_ids_before_fan_out()
    {
        var configuration = ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"events",
              "Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
              "Subscriptions":[{"Name":"first"},{"Name":"second"}]}]}]}}
            """);
        using var store = new QueueMetadataStore();
        store.SeedQueues(configuration, message => Assert.Fail(message));
        using var routing = new NativeRouting(store, new NativeEntityRegistry(), sharedStorage: null);
        var topic = routing.GetTopic("events");
        var first = topic.Subscriptions["first"];
        var second = topic.Subscriptions["second"];

        foreach (var id in new[] { "dup", "dup", "other" })
        {
            using var message = new AmqpMessage
            {
                BodySection = new Data { Binary = "x"u8.ToArray() },
                Properties = new Properties()
            };
            message.Properties.SetMessageId(id);
            routing.Publish("events", Encode(message));
        }

        Assert.Equal(["dup", "other"], first.Peek().Select(message => message.MessageId));
        Assert.Equal(["dup", "other"], second.Peek().Select(message => message.MessageId));
    }

    [Fact]
    public void Standalone_topic_failed_routing_does_not_record_message_id()
    {
        var configuration = ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"events",
              "Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
              "Subscriptions":[{"Name":"all"}]}]}]}}
            """);
        using var store = new QueueMetadataStore();
        store.SeedQueues(configuration, message => Assert.Fail(message));
        using var routing = new NativeRouting(store, new NativeEntityRegistry(), sharedStorage: null);
        var subscription = routing.GetTopic("events").Subscriptions["all"];

        using var failed = new AmqpMessage
        {
            BodySection = new Data { Binary = "failed"u8.ToArray() },
            Properties = new Properties(),
            ApplicationProperties = new ApplicationProperties()
        };
        failed.Properties.SetMessageId("retry-id");
        failed.ApplicationProperties.Map[new Symbol("not-a-string-key")] = "value";
        var failedWire = Encode(failed);
        Assert.Throws<InvalidDataException>(() => routing.Publish("events", failedWire));

        using var valid = new AmqpMessage
        {
            BodySection = new Data { Binary = "accepted"u8.ToArray() },
            Properties = new Properties()
        };
        valid.Properties.SetMessageId("retry-id");
        routing.Publish("events", Encode(valid));

        var message = Assert.Single(subscription.Peek());
        Assert.Equal("retry-id", message.MessageId);
        using var decoded = AmqpMessage.Decode(new ByteBuffer(
            message.Payload, 0, message.Payload.Length, message.Payload.Length));
        Assert.Equal("accepted"u8.ToArray(), Assert.IsType<Data>(decoded.BodySection).Binary);
    }

    [Fact]
    public void Large_actionless_and_action_copies_keep_payload_and_properties_separate()
    {
        var configuration = ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"events","Subscriptions":[
              {"Name":"all"},
              {"Name":"acted","Rules":[{"Name":"filter","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"user.kind = 'x'"},"Action":{"SqlExpression":"SET routed = 'yes'"}}}]},
              {"Name":"explicit","Rules":[{"Name":"notice","Properties":{"FilterType":"Correlation","CorrelationFilter":{"Label":"notice"}}}]}
            ]}]}]}}
            """);
        using var store = new QueueMetadataStore();
        store.SeedQueues(configuration, message => Assert.Fail(message));
        using var routing = new NativeRouting(store, new NativeEntityRegistry(), sharedStorage: null);
        var topic = routing.GetTopic("events");
        var subscriptions = new Dictionary<string, MessageQueue>
        {
            ["all"] = topic.Subscriptions["all"],
            ["acted"] = topic.Subscriptions["acted"],
            ["explicit"] = topic.Subscriptions["explicit"]
        };
        var body = Enumerable.Range(0, 250 * 1024).Select(index => (byte)(index % 251)).ToArray();
        using var message = new AmqpMessage
        {
            BodySection = new Data { Binary = body },
            Properties = new Properties { Subject = "notice" },
            ApplicationProperties = new ApplicationProperties()
        };
        message.Properties.SetMessageId("large-message");
        message.ApplicationProperties["kind"] = "x";
        message.ApplicationProperties["binary"] = new byte[] { 3, 4 };
        routing.Publish("events", Encode(message));

        foreach (var (name, queue) in subscriptions)
        {
            var routed = Assert.Single(queue.Peek());
            using var decoded = AmqpMessage.Decode(new ByteBuffer(
                routed.Payload, 0, routed.Payload.Length, routed.Payload.Length));
            Assert.Equal(body, Assert.IsType<Data>(decoded.BodySection).Binary);
            Assert.Equal("large-message", decoded.Properties.GetMessageId());
            Assert.Equal("notice", decoded.Properties.Subject);
            Assert.Equal("x", decoded.ApplicationProperties["kind"]);
            Assert.Equal(new byte[] { 3, 4 }, Assert.IsType<byte[]>(decoded.ApplicationProperties["binary"]));
            Assert.Equal(name == "acted", decoded.ApplicationProperties.Map.ContainsKey("routed"));
            Assert.Equal(name == "acted", routed.UserProperties.ContainsKey("routed"));
        }
    }

    [Fact]
    public void Rejects_unknown_filter_configuration_before_endpoint_creation()
    {
        var topic = new TopicConfiguration(
            "events",
            new TopicProperties(null, null, null),
            [
                new SubscriptionConfiguration(
                    "unknown",
                    new SubscriptionProperties(null, null, null, null, null, null, null),
                    [new RuleConfiguration("unsupported", new UnknownRuleFilter(), null)])
            ]);
        using var store = new QueueMetadataStore();
        var metadata = new TopicMetadata(
            "events",
            """<TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><Status>Active</Status></TopicDescription>""",
            topic,
            IsConfigurationOwned: false);
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(metadata));

        Assert.Throws<ArgumentException>(() => new NativeRouting(
            store, new NativeEntityRegistry(), sharedStorage: null));
    }

    private static byte[] Encode(AmqpMessage message)
    {
        var buffer = message.Encode();
        return buffer.Buffer.AsSpan(buffer.Offset, buffer.Length).ToArray();
    }

    private sealed record UnknownRuleFilter : RuleFilter;
}
