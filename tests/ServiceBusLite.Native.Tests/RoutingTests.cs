using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class RoutingTests
{
    [Fact]
    public void Scalar_evaluation_preserves_original_wire_and_untouched_action_properties()
    {
        using var fixture = new RoutingFixture(
            """
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events","Subscriptions":[
              {"Name":"all"},
              {"Name":"acted","Rules":[
                {"Name":"match","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"Price < 0 AND EXISTS(BadTime) AND BadTime IS NOT NULL"},"Action":{"SqlExpression":"SET Adjusted = Price + 1"}}},
                {"Name":"skip","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"BadTime = BadTime OR ShortValue = 0 OR OtherTime = ValidTime"}}}
              ]}
            ]}]}]}}
            """
        );
        byte[] wire = RoutingMessages.Encode(
            messageId: "scalar-copy",
            applicationProperties: new Dictionary<string, object?>
            {
                ["Price"] = -1.0000000000000000000000000001m,
                ["ValidTime"] = DateTimeOffset.UnixEpoch,
                ["BadTime"] = new DescribedType(
                    new AmqpSymbol(AmqpConstants.DateTimeOffsetName),
                    long.MaxValue
                ),
                ["OtherTime"] = new DescribedType(
                    new AmqpSymbol("other"),
                    DateTimeOffset.UnixEpoch.UtcTicks
                ),
                ["ShortValue"] = new AmqpDecimal([0x32, 0x80, 0, 0]),
            }
        );
        byte[] original = [.. wire];
        fixture.Routing.Publish("events", wire);
        var subscriptions = fixture.Routing.GetTopic("events").Subscriptions;
        Assert.Equal(
            original,
            Assert.Single(RoutingMessages.Receive(subscriptions["all"], 1)).Payload
        );
        Assert.Equal(1, subscriptions["acted"].Count);
        var copy = Assert.Single(RoutingMessages.Receive(subscriptions["acted"], 1));
        var properties = AmqpMessageCodec.DecodeEnvelope(copy.Payload).ApplicationProperties!;
        Assert.True(Assert.IsType<AmqpDecimal>(properties["Adjusted"]).TryGetSdkDecimal(out decimal adjusted));
        Assert.Equal(-0.0000000000000000000000000001m, adjusted);
        var before = AmqpMessageCodec.DecodeEnvelope(original).ApplicationProperties!;
        Assert.Equal(before["Price"], properties["Price"]);
        Assert.Equal(before["ShortValue"], properties["ShortValue"]);
        foreach (string key in new[] { "ValidTime", "BadTime", "OtherTime" })
        {
            var expected = Assert.IsType<DescribedType>(before[key]);
            var actual = Assert.IsType<DescribedType>(properties[key]);
            Assert.Equal(expected.Descriptor, actual.Descriptor);
            Assert.Equal(expected.Value, actual.Value);
        }
    }

    [Fact]
    public void Routes_correlation_and_sql_rules_with_isolated_actions_and_unchanged_sections()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events","Subscriptions":[
              {"Name":"explicit","Rules":[
                {"Name":"notice","Properties":{"FilterType":"Correlation","CorrelationFilter":{"Label":"notice","Properties":{"Region":"east"}}}},
                {"Name":"important","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"user.Priority >= 2"},"Action":{"SqlExpression":"SET routed = 'yes'; SET copiedRegion = user.Region"}}}
              ]},
              {"Name":"default"}
            ]}]}]}}
            """);
        byte[] body = [0, 1, 2, 255];
        byte[] wire = RoutingMessages.Encode(
            messageId: "message-1",
            subject: "notice",
            correlationId: "corr-1",
            contentType: "application/octet-stream",
            sessionId: "session-1",
            partitionKey: "partition-1",
            applicationProperties: new Dictionary<string, object?>
            {
                ["Region"] = "east",
                ["Priority"] = 2,
                ["binary"] = new byte[] { 3, 4 }
            },
            body: body);
        fixture.Routing.Publish("events", wire);

        var topic = fixture.Routing.GetTopic("events");
        List<ReceivedMessage> explicitMessages = RoutingMessages.Receive(topic.Subscriptions["explicit"], 2);
        List<ReceivedMessage> fallbackMessages = RoutingMessages.Receive(topic.Subscriptions["default"], 1);
        ReceivedMessage unmodified = explicitMessages[0];
        ReceivedMessage acted = explicitMessages[1];
        ReceivedMessage fallback = Assert.Single(fallbackMessages);

        Assert.Equal("notice", unmodified.Subject);
        Assert.Equal("message-1", unmodified.MessageId);
        Assert.Equal("corr-1", unmodified.CorrelationId);
        Assert.Equal("partition-1", unmodified.PartitionKey);
        Assert.Equal("east", unmodified.UserProperties["Region"]);
        Assert.False(unmodified.UserProperties.ContainsKey("routed"));

        Assert.Equal("yes", acted.UserProperties["routed"]);
        Assert.Equal("east", acted.UserProperties["copiedRegion"]);
        Assert.Equal("notice", acted.Subject);
        Assert.False(fallback.UserProperties.ContainsKey("routed"));

        AmqpEnvelope before = AmqpMessageCodec.DecodeEnvelope(wire);
        AmqpEnvelope unmodifiedEnvelope = AmqpMessageCodec.DecodeEnvelope(unmodified.Payload);
        AmqpEnvelope actedEnvelope = AmqpMessageCodec.DecodeEnvelope(acted.Payload);
        Assert.Equal(body, unmodifiedEnvelope.Body.DataBytes.ToArray());
        Assert.Equal(body, actedEnvelope.Body.DataBytes.ToArray());
        Assert.Equal("application/octet-stream", unmodifiedEnvelope.Properties?.ContentType?.Value);
        Assert.Equal("application/octet-stream", actedEnvelope.Properties?.ContentType?.Value);
        Assert.Equal("notice", actedEnvelope.Subject);
        Assert.Equal("message-1", actedEnvelope.MessageId);
        Assert.Equal("partition-1", actedEnvelope.PartitionKey);
        Assert.Equal(new byte[] { 3, 4 }, Assert.IsType<byte[]>(actedEnvelope.ApplicationProperties!["binary"]));
        Assert.Equal(NonApplicationSections(before), NonApplicationSections(actedEnvelope));
        Assert.Equal(NonApplicationSections(before), NonApplicationSections(unmodifiedEnvelope));

        ((byte[])acted.UserProperties["binary"]!)[0] = 9;
        Assert.Equal(new byte[] { 3, 4 }, Assert.IsType<byte[]>(AmqpMessageCodec.DecodeEnvelope(acted.Payload)
            .ApplicationProperties!["binary"]));
        Assert.Equal(new byte[] { 3, 4 }, Assert.IsType<byte[]>(unmodified.UserProperties["binary"]!));
        Assert.Equal(new byte[] { 3, 4 }, Assert.IsType<byte[]>(fallback.UserProperties["binary"]!));
    }

    [Fact]
    public void Batch_publish_fans_out_in_order_and_suppresses_duplicate_ids()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
              "Subscriptions":[{"Name":"first"},{"Name":"second"}]}]}]}}
            """);
        byte[] batch = RoutingMessages.BuildBatch(
            RoutingMessages.Encode(messageId: "dup", body: "first"u8.ToArray()),
            RoutingMessages.Encode(messageId: "dup", body: "duplicate"u8.ToArray()),
            RoutingMessages.Encode(messageId: "other", body: "third"u8.ToArray()));

        fixture.Routing.Publish("events", batch, AmqpMessageCodec.BatchedMessageFormat);

        var topic = fixture.Routing.GetTopic("events");
        foreach (string subscription in new[] { "first", "second" })
        {
            List<ReceivedMessage> messages = RoutingMessages.Receive(topic.Subscriptions[subscription], 2);
            Assert.Equal(["dup", "other"], messages.Select(message => message.MessageId));
            Assert.Equal(["first", "third"], messages.Select(message =>
                System.Text.Encoding.UTF8.GetString(AmqpMessageCodec.DecodeEnvelope(message.Payload).Body.DataBytes.Span)));
            Assert.Equal(0, topic.Subscriptions[subscription].Count);
        }
    }

    [Fact]
    public void Failed_routing_does_not_record_topic_duplicate_history()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
              "Subscriptions":[{"Name":"all"},{"Name":"sessions","Properties":{"RequiresSession":true}}]}]}]}}
            """);
        byte[] missingSession = RoutingMessages.Encode(messageId: "retry-id", body: "failed"u8.ToArray());
        AmqpException error = Assert.Throws<AmqpException>(() => fixture.Routing.Publish("events", missingSession));
        Assert.Equal(AmqpErrorCode.InvalidField, error.Error.Condition);

        byte[] valid = RoutingMessages.Encode(
            messageId: "retry-id",
            sessionId: "session-1",
            body: "accepted"u8.ToArray());
        fixture.Routing.Publish("events", valid);

        var topic = fixture.Routing.GetTopic("events");
        ReceivedMessage message = Assert.Single(RoutingMessages.Receive(topic.Subscriptions["all"], 1));
        Assert.Equal("retry-id", message.MessageId);
        Assert.Equal("accepted", System.Text.Encoding.UTF8.GetString(
            AmqpMessageCodec.DecodeEnvelope(message.Payload).Body.DataBytes.Span));
    }

    [Fact]
    public void Topic_duplicate_window_expires_with_time_provider()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
              "Subscriptions":[{"Name":"all"}]}]}]}}
            """);
        byte[] wire = RoutingMessages.Encode(messageId: "window-id");
        fixture.Routing.Publish("events", wire);
        fixture.Routing.Publish("events", wire);
        var queue = fixture.Routing.GetTopic("events").Subscriptions["all"];
        Assert.Single(RoutingMessages.Receive(queue, 1));

        fixture.Clock.Advance(TimeSpan.FromMinutes(5) + TimeSpan.FromSeconds(1));
        fixture.Routing.Publish("events", wire);
        Assert.Single(RoutingMessages.Receive(queue, 1));
    }

    [Fact]
    public void Durable_topic_duplicate_history_survives_restart()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-native-routing-duplicates-");
        try
        {
            string databasePath = Path.Combine(directory.FullName, "broker.db");
            const string config = """
                {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
                  "Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                  "Subscriptions":[{"Name":"first"}]}]}]}}
                """;
            {
                using var first = new RoutingFixture(config, databasePath);
                first.Routing.Publish("events", RoutingMessages.Encode(messageId: "persisted", body: "first"u8.ToArray()));
            }

            {
                using var second = new RoutingFixture(config, databasePath);
                second.Routing.Publish("events", RoutingMessages.Encode(messageId: "persisted", body: "duplicate"u8.ToArray()));
                second.Routing.Publish("events", RoutingMessages.Encode(messageId: "fresh", body: "second"u8.ToArray()));
                var queue = second.Routing.GetTopic("events").Subscriptions["first"];
                List<ReceivedMessage> messages = RoutingMessages.Receive(queue, 2);
                Assert.Equal(["persisted", "fresh"], messages.Select(message => message.MessageId));
                Assert.Equal(["first", "second"], messages.Select(message =>
                    System.Text.Encoding.UTF8.GetString(AmqpMessageCodec.DecodeEnvelope(message.Payload).Body.DataBytes.Span)));
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public void Topic_scheduling_waits_for_due_time_and_honors_cancellation()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Subscriptions":[{"Name":"first"},{"Name":"second"}]}]}]}}
            """);
        DateTimeOffset due = fixture.Clock.GetUtcNow().AddMinutes(5);
        long[] cancelled = fixture.Routing.Publish(
            "events",
            RoutingMessages.Encode(messageId: "cancel", scheduledEnqueueTime: due, body: "cancel"u8.ToArray()));
        long[] dueSequence = fixture.Routing.Publish(
            "events",
            RoutingMessages.Encode(messageId: "due", scheduledEnqueueTime: due, body: "due"u8.ToArray()));
        long[] laterSequence = fixture.Routing.Publish(
            "events",
            RoutingMessages.Encode(messageId: "not-due", scheduledEnqueueTime: due.AddMinutes(1), body: "later"u8.ToArray()));
        Assert.Single(cancelled);
        Assert.Single(dueSequence);
        Assert.Single(laterSequence);

        var topic = fixture.Routing.GetTopic("events");
        Assert.Equal(3, topic.Scheduled.Inspect(MessageState.Scheduled).Counts.Scheduled);
        Assert.Equal(0, topic.Subscriptions["first"].Count);
        Assert.True(topic.Scheduled.CancelScheduled(cancelled[0]));
        Assert.Equal(2, topic.Scheduled.Inspect(MessageState.Scheduled).Counts.Scheduled);

        fixture.Routing.PublishDue();
        Assert.Equal(0, topic.Subscriptions["first"].Count);

        fixture.Clock.Advance(TimeSpan.FromMinutes(5));
        fixture.Routing.PublishDue();

        foreach (string subscription in new[] { "first", "second" })
        {
            ReceivedMessage message = Assert.Single(RoutingMessages.Receive(topic.Subscriptions[subscription], 1));
            Assert.Equal("due", message.MessageId);
            Assert.Equal(0, topic.Subscriptions[subscription].Count);
        }

        Assert.Equal(1, topic.Scheduled.Inspect(MessageState.Scheduled).Counts.Scheduled);
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        fixture.Routing.PublishDue();
        foreach (string subscription in new[] { "first", "second" })
        {
            ReceivedMessage message = Assert.Single(RoutingMessages.Receive(topic.Subscriptions[subscription], 1));
            Assert.Equal("not-due", message.MessageId);
        }

        Assert.Equal(0, topic.Scheduled.Inspect(MessageState.Scheduled).Counts.Scheduled);
    }

    [Fact]
    public void Large_action_and_actionless_copies_preserve_payload_and_properties_independently()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events","Subscriptions":[
              {"Name":"all"},
              {"Name":"acted","Rules":[{"Name":"filter","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"user.kind = 'x'"},"Action":{"SqlExpression":"SET routed = 'yes'"}}}]},
              {"Name":"explicit","Rules":[{"Name":"notice","Properties":{"FilterType":"Correlation","CorrelationFilter":{"Label":"notice"}}}]}
            ]}]}]}}
            """);
        byte[] body = [.. Enumerable.Range(0, 250 * 1024).Select(index => (byte)(index % 251))];
        byte[] wire = RoutingMessages.Encode(
            messageId: "large-message",
            subject: "notice",
            applicationProperties: new Dictionary<string, object?>
            {
                ["kind"] = "x",
                ["binary"] = new byte[] { 3, 4 }
            },
            body: body);
        fixture.Routing.Publish("events", wire);

        var topic = fixture.Routing.GetTopic("events");
        foreach (string subscription in new[] { "all", "acted", "explicit" })
        {
            ReceivedMessage routed = Assert.Single(RoutingMessages.Receive(topic.Subscriptions[subscription], 1));
            AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(routed.Payload);
            Assert.Equal(body, envelope.Body.DataBytes.ToArray());
            Assert.Equal("large-message", envelope.MessageId);
            Assert.Equal("notice", envelope.Subject);
            Assert.Equal("x", envelope.ApplicationProperties!["kind"]);
            Assert.Equal(new byte[] { 3, 4 }, Assert.IsType<byte[]>(envelope.ApplicationProperties["binary"]));
            Assert.Equal(subscription == "acted", envelope.ApplicationProperties.ContainsKey("routed"));
            Assert.Equal(subscription == "acted", routed.UserProperties.ContainsKey("routed"));
        }
    }

    [Fact]
    public void Publishes_amqp_message_callback_input()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Subscriptions":[{"Name":"all"}]}]}]}}
            """);
        using var message = AmqpMessage.Create(new Data
        {
            Value = new ArraySegment<byte>("callback-body"u8.ToArray())
        });
        message.Properties.MessageId = "callback-id";
        message.ApplicationProperties.Map["key"] = "value";

        fixture.Routing.Publish("events", message);

        ReceivedMessage received = Assert.Single(RoutingMessages.Receive(
            fixture.Routing.GetTopic("events").Subscriptions["all"], 1));
        Assert.Equal("callback-id", received.MessageId);
        Assert.Equal("value", received.UserProperties["key"]);
        var envelope = AmqpMessageCodec.DecodeEnvelope(received.Payload);
        Assert.Equal("callback-body"u8.ToArray(), envelope.Body.DataBytes.ToArray());
    }

    private static byte[][] NonApplicationSections(AmqpEnvelope envelope)
    {
        var sections = new List<byte[]>();
        foreach (AmqpSectionSpan section in envelope.Sections)
        {
            if (section.Kind != AmqpSectionKind.ApplicationProperties)
            {
                sections.Add(envelope.GetSectionBytes(section).ToArray());
            }
        }

        return [.. sections];
    }
}
