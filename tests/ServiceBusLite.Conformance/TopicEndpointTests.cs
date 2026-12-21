using Amqp;
using Amqp.Framing;
using Amqp.Types;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using AmqpMessage = Amqp.Message;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class TopicEndpointTests
{
    [Fact]
    public void Routes_wire_message_to_default_and_matching_rules_with_isolated_actions()
    {
        var config = ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"events","Subscriptions":[
              {"Name":"explicit","Rules":[
                {"Name":"notice","Properties":{"FilterType":"Correlation","CorrelationFilter":{"Label":"notice","Properties":{"Region":"east"}}}},
                {"Name":"important","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"user.Priority >= 2"},"Action":{"SqlExpression":"SET routed = 'yes'; SET copiedRegion = user.Region"}}}
              ]},
              {"Name":"default"}
            ]}]}]}}
            """).Topics[0];
        var explicitQueue = new MessageQueue("explicit");
        var defaultQueue = new MessageQueue("default");
        var endpoint = new TopicEndpoint(config, new Dictionary<string, MessageQueue>
        {
            ["explicit"] = explicitQueue,
            ["default"] = defaultQueue
        });

        var body = new byte[] { 0, 1, 2, 255 };
        var message = new AmqpMessage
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

        endpoint.ProcessMessage(message);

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
            var decoded = AmqpMessage.Decode(new ByteBuffer(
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

        Assert.Throws<ArgumentException>(() => new TopicEndpoint(
            topic, new Dictionary<string, MessageQueue> { ["unknown"] = new MessageQueue("unknown") }));
    }

    private sealed record UnknownRuleFilter : RuleFilter;
}
