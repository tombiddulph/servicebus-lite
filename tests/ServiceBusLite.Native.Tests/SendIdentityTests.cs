using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class SendIdentityTests
{
    [Fact]
    public void Send_and_delivery_own_their_bytes_and_preserve_noncanonical_data_and_footer()
    {
        // Long-form binary length for a one-byte section, another data section and an empty footer.
        byte[] tail =
        [
            0, 0x53, 0x75, 0xb0, 0, 0, 0, 1, 42,
            0, 0x53, 0x75, 0xa0, 1, 43,
            0, 0x53, 0x78, 0xc1, 1, 0,
        ];
        byte[] prefix = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = 42ul, FieldMask = 1 },
        });
        byte[] wire = [.. prefix, .. tail];
        Message sent = Assert.Single(AmqpMessageCodec.DecodeSend(wire, 0));
        byte[] expected = [.. wire];
        Array.Clear(wire);
        Array.Clear(sent.Payload);
        Assert.Equal(expected, sent.Payload);

        using var queue = new MessageQueue("orders");
        queue.Enqueue(sent);
        ReceivedMessage received = queue.Receive(ReceiveMode.PeekLock)!;
        using var delivery = AmqpMessageCodec.CreateDelivery(
            received, false, received.State, includeLockTokenAnnotation: true);
        byte[] delivered = AmqpMessageCodec.Encode(delivery);
        Assert.True(delivered.AsSpan().EndsWith(tail));
        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(delivered);
        Assert.Equal(42ul, view.MessageId);
        Assert.Equal(new Guid(Convert.FromHexString(received.LockToken!)), view.DeliveryAnnotations!["x-opt-lock-token"]);
        Assert.Equal(expected, received.Payload);
    }

    [Fact]
    public void Send_rejects_invalid_data_even_when_only_metadata_is_needed()
    {
        byte[][] malformed =
        [
            [0, 0x53, 0x75, 0xa0, 2, 1],
            [0, 0x53, 0x75, 0xb0, 0xff, 0xff, 0xff, 0xff],
            [0, 0x53, 0x75, 0xa1, 1, 65],
            [0, 0x53, 0x75, 0xa0, 0, 0, 0x53, 0x77, 0x40],
            [0, 0x53, 0x75, 0xa0, 0, 0, 0x53, 0x78, 0xc1, 2, 0],
        ];
        foreach (byte[] wire in malformed)
        {
            Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSend(wire, 0));
            Assert.Throws<InvalidDataException>(() =>
                AmqpMessageCodec.DecodeSend(BuildBatch(wire), AmqpMessageCodec.BatchedMessageFormat));
        }
    }

    [Fact]
    public void Batch_schedule_follows_each_inner_message_and_invalid_types_still_fail_queue_validation()
    {
        var due = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
        static byte[] Scheduled(object value) => AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            MessageAnnotations = new AmqpAnnotationCollection(
                [new(new AmqpSymbol("x-opt-scheduled-enqueue-time"), value)]),
            Body = AmqpBody.FromData([[1, 2]]),
        });

        byte[] batch = BuildBatch(Scheduled(due.UtcDateTime), MessageWithBody(3, "now"), Scheduled(42L));
        var messages = AmqpMessageCodec.DecodeSend(batch, AmqpMessageCodec.BatchedMessageFormat);
        Array.Clear(batch);
        Assert.Equal(due, AmqpMessageCodec.ScheduledEnqueueTime(messages[0]));
        Assert.Null(AmqpMessageCodec.ScheduledEnqueueTime(messages[1]));
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.ScheduledEnqueueTime(messages[2]));
        // A message reconstructed from canonical bytes has no transient ingress metadata.
        Assert.Equal(due, AmqpMessageCodec.ScheduledEnqueueTime(new Message { Payload = messages[0].Payload }));
        Assert.Equal("now", AmqpMessageCodec.DecodeEnvelope(messages[1].Payload).MessageId);
    }

    [Fact]
    public void Decode_keeps_canonical_bytes_and_missing_id_while_DecodeSend_assigns_stable_id()
    {
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Header = new AmqpHeader { Ttl = 5000, FieldMask = 0x04 },
            MessageAnnotations = new AmqpAnnotationCollection(
                [new(new AmqpSymbol("x-opt-partition-key"), "partition-1")]),
            ApplicationProperties = new Dictionary<string, object?> { ["kind"] = "order" },
            Body = AmqpBody.FromData(["payload"u8.ToArray()]),
            Footer = new AmqpAnnotationCollection([new(new AmqpSymbol("x-opt-foot"), "end")]),
        });
        byte[] snapshot = [.. wire];

        Message decoded = AmqpMessageCodec.DecodeSingle(wire);
        Assert.Equal(wire, decoded.Payload);
        Assert.Null(decoded.MessageId);

        Message sent = Assert.Single(AmqpMessageCodec.DecodeSend(wire, AmqpMessageCodec.MessageFormat));
        Assert.Equal(snapshot, wire);
        string generated = Assert.IsType<string>(sent.MessageId);
        Assert.True(Guid.TryParseExact(generated, "N", out _), $"Unexpected generated id '{generated}'.");
        Assert.Equal(generated, Assert.IsType<string>(AmqpMessageCodec.DecodeEnvelope(sent.Payload).MessageId));
        Assert.NotEqual(wire, sent.Payload);
        Assert.Equal(snapshot, decoded.Payload);

        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(sent.Payload);
        Assert.Equal("partition-1", view.PartitionKey);
        Assert.Equal(TimeSpan.FromMilliseconds(5000), view.TimeToLive);
        Assert.Equal("order", view.ApplicationProperties!["kind"]);
        Assert.Equal("payload"u8.ToArray(), view.Body.DataBytes.ToArray());
        Assert.Equal("end", view.Footer!["x-opt-foot"]);

        AmqpEnvelope original = AmqpMessageCodec.DecodeEnvelope(wire);
        foreach (AmqpSectionSpan span in original.Sections)
        {
            Assert.Equal(
                original.GetSectionBytes(span).ToArray(),
                view.GetSectionBytes(FindSection(view, span.Kind)).ToArray());
        }

        Message second = Assert.Single(AmqpMessageCodec.DecodeSend(sent.Payload, AmqpMessageCodec.MessageFormat));
        Assert.Equal(sent.Payload, second.Payload);
        Assert.Equal(generated, second.MessageId);
    }

    [Fact]
    public void DecodeSend_rewrites_missing_id_in_existing_properties_without_changing_typed_fields()
    {
        var correlation = Guid.Parse("11111111-2222-3333-4444-555555555555");
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties
            {
                Subject = "subject",
                CorrelationId = correlation,
                GroupId = "session-1",
                FieldMask = 1u << 3 | 1u << 5 | 1u << 10,
            },
            Body = AmqpBody.FromValue("body"),
        });

        Message sent = Assert.Single(AmqpMessageCodec.DecodeSend(wire, AmqpMessageCodec.MessageFormat));
        string generated = Assert.IsType<string>(sent.MessageId);
        Assert.True(Guid.TryParseExact(generated, "N", out _));

        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(sent.Payload);
        Assert.Equal(generated, Assert.IsType<string>(view.MessageId));
        Assert.Equal(correlation, view.CorrelationId);
        Assert.Equal("subject", view.Subject);
        Assert.Equal("session-1", view.SessionId);
        Assert.Equal("body", view.Body.Value);
        AmqpSectionSpan value = FindSection(view, AmqpSectionKind.AmqpValue);
        Assert.Equal([0x00, 0x53, 0x77, 0xa1, 0x04, 0x62, 0x6f, 0x64, 0x79],
            view.GetSectionBytes(value).ToArray());
    }

    [Fact]
    public void DecodeSend_preserves_existing_typed_ids_and_exact_canonical_bytes()
    {
        var guid = Guid.Parse("01234567-89ab-cdef-0123-456789abcdef");
        (object? Typed, string? Text)[] cases =
        [
            ("text-id", "text-id"),
            (42ul, "42"),
            (guid, guid.ToString()),
            (new byte[] { 1, 2, 255 }, "AQL/"),
        ];

        foreach ((object? typed, string? text) in cases)
        {
            byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
            {
                Properties = new AmqpProperties
                {
                    MessageId = typed,
                    CorrelationId = typed,
                    FieldMask = 0x21,
                },
                Body = AmqpBody.FromValue("body"),
            });

            Message sent = Assert.Single(AmqpMessageCodec.DecodeSend(wire, AmqpMessageCodec.MessageFormat));
            Assert.Equal(wire, sent.Payload);
            Assert.Equal(text, sent.MessageId);
            Assert.Equal(text, sent.CorrelationId);
            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(sent.Payload);
            if (typed is byte[] bytes)
            {
                Assert.Equal(bytes, Assert.IsType<byte[]>(view.MessageId));
                Assert.Equal(bytes, Assert.IsType<byte[]>(view.CorrelationId));
            }
            else
            {
                Assert.Equal(typed, view.MessageId);
                Assert.Equal(typed, view.CorrelationId);
            }
        }
    }

    [Fact]
    public void DecodeSend_batch_assigns_unique_ids_only_to_messages_missing_them()
    {
        byte[] missingFirst = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            ApplicationProperties = new Dictionary<string, object?> { ["index"] = 1 },
            Body = AmqpBody.FromData(["one"u8.ToArray()]),
        });
        byte[] typedSecond = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = 2ul, FieldMask = 0x1 },
            Body = AmqpBody.FromData(["two"u8.ToArray()]),
        });
        byte[] missingThird = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Body = AmqpBody.FromData(["three"u8.ToArray()]),
        });
        byte[] batch = BuildBatch(missingFirst, typedSecond, missingThird);

        IReadOnlyList<Message> decoded = AmqpMessageCodec.Decode(batch, AmqpMessageCodec.BatchedMessageFormat);
        Assert.Null(decoded[0].MessageId);
        Assert.Equal(missingFirst, decoded[0].Payload);
        Assert.Null(decoded[2].MessageId);

        IReadOnlyList<Message> sent = AmqpMessageCodec.DecodeSend(batch, AmqpMessageCodec.BatchedMessageFormat);
        Assert.Equal(3, sent.Count);
        Assert.Equal(missingFirst, decoded[0].Payload);
        Assert.Equal(typedSecond, sent[1].Payload);
        Assert.Equal("2", sent[1].MessageId);
        Assert.True(AmqpMessageCodec.DecodeEnvelope(sent[1].Payload).MessageId is ulong);

        string firstId = Assert.IsType<string>(sent[0].MessageId);
        string thirdId = Assert.IsType<string>(sent[2].MessageId);
        Assert.True(Guid.TryParseExact(firstId, "N", out _));
        Assert.True(Guid.TryParseExact(thirdId, "N", out _));
        Assert.NotEqual(firstId, thirdId);
        Assert.Equal(firstId, Assert.IsType<string>(AmqpMessageCodec.DecodeEnvelope(sent[0].Payload).MessageId));
        Assert.Equal(thirdId, Assert.IsType<string>(AmqpMessageCodec.DecodeEnvelope(sent[2].Payload).MessageId));
        Assert.Equal("one"u8.ToArray(), AmqpMessageCodec.DecodeEnvelope(sent[0].Payload).Body.DataBytes.ToArray());
        Assert.Equal("three"u8.ToArray(), AmqpMessageCodec.DecodeEnvelope(sent[2].Payload).Body.DataBytes.ToArray());
        Assert.Equal(1, sent[0].UserProperties["index"]);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void Generated_id_respects_the_canonical_zero_width_budget(bool batch, bool groupSequence)
    {
        // Full-width zero becomes ulong0 (correlation-id) or uint0 (group-sequence).
        // The AMQP value array has one zero-width true per element.
        byte[] properties = groupSequence
            ? [0, 0x53, 0x73, 0xc0, 17, 12, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40,
                0x40, 0x40, 0x40, 0x40, 0x40, 0x70, 0, 0, 0, 0]
            : [0, 0x53, 0x73, 0xc0, 15, 6, 0x40, 0x40, 0x40, 0x40, 0x40,
                0x80, 0, 0, 0, 0, 0, 0, 0, 0];
        byte[] Wire(int count) =>
        [
            .. properties, 0, 0x53, 0x77, 0xf0, 0, 0, 0, 5,
            0, (byte)(count >> 16), (byte)(count >> 8), (byte)count, 0x41,
        ];
        IReadOnlyList<Message> Send(byte[] wire) => batch
            ? AmqpMessageCodec.DecodeSend(BuildBatch(MessageWithBody(1, "first"), wire),
                AmqpMessageCodec.BatchedMessageFormat)
            : AmqpMessageCodec.DecodeSend(wire, AmqpMessageCodec.MessageFormat);

        byte[] atLimit = Wire(65536);
        AmqpEnvelope original = AmqpMessageCodec.DecodeEnvelope(atLimit);
        Assert.Throws<InvalidDataException>(() => Send(atLimit));

        Message accepted = Send(Wire(65535))[^1];
        AmqpEnvelope canonical = AmqpMessageCodec.DecodeEnvelope(accepted.Payload);
        Assert.NotNull(accepted.MessageId);
        Assert.Equal(accepted.MessageId, canonical.MessageId);
        Assert.Equal(original.CorrelationId, canonical.CorrelationId);
        Assert.Equal(original.Properties!.GroupSequence, canonical.Properties!.GroupSequence);
    }

    [Fact]
    public void DecodeSend_applies_size_limit_before_and_after_assigning_an_id()
    {
        byte[] oversized = new byte[AmqpMessageCodec.MaxMessageSize + 1];
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSend(oversized, AmqpMessageCodec.MessageFormat));

        int withIdOverhead = MessageLengthWithBody(200 * 1024, "existing") - 200 * 1024;
        byte[] exactWithId = MessageWithBody(AmqpMessageCodec.MaxMessageSize - withIdOverhead, "existing");
        Assert.Equal(AmqpMessageCodec.MaxMessageSize, exactWithId.Length);
        Message kept = Assert.Single(AmqpMessageCodec.DecodeSend(exactWithId, AmqpMessageCodec.MessageFormat));
        Assert.Equal(exactWithId, kept.Payload);
        Assert.Equal("existing", kept.MessageId);

        int withoutIdOverhead = MessageLengthWithBody(200 * 1024, null) - 200 * 1024;
        byte[] exactWithoutId = MessageWithBody(AmqpMessageCodec.MaxMessageSize - withoutIdOverhead, null);
        Assert.Equal(AmqpMessageCodec.MaxMessageSize, exactWithoutId.Length);
        Assert.Equal(exactWithoutId, AmqpMessageCodec.DecodeSingle(exactWithoutId).Payload);
        Assert.Throws<InvalidDataException>(() =>
            AmqpMessageCodec.DecodeSend(exactWithoutId, AmqpMessageCodec.MessageFormat));

        byte[] nearLimitWithoutId = MessageWithBody(
            AmqpMessageCodec.MaxMessageSize - withoutIdOverhead - 128,
            null);
        Message grown = Assert.Single(AmqpMessageCodec.DecodeSend(nearLimitWithoutId, AmqpMessageCodec.MessageFormat));
        Assert.True(Guid.TryParseExact(Assert.IsType<string>(grown.MessageId), "N", out _));
        Assert.InRange(grown.Payload.Length, nearLimitWithoutId.Length + 1, AmqpMessageCodec.MaxMessageSize);
    }

    [Fact]
    public void Topic_publish_and_transactional_prepare_assign_stable_ids_including_batches()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Subscriptions":[{"Name":"all"}]}]}]}}
            """);
        byte[] single = RoutingMessages.Encode(body: "single"u8.ToArray());
        fixture.Routing.Publish("events", single);
        ReceivedMessage receivedSingle = Assert.Single(
            RoutingMessages.Receive(fixture.Routing.GetTopic("events").Subscriptions["all"], 1));
        string singleId = Assert.IsType<string>(receivedSingle.MessageId);
        Assert.True(Guid.TryParseExact(singleId, "N", out _));
        Assert.Equal(singleId, Assert.IsType<string>(AmqpMessageCodec.DecodeEnvelope(receivedSingle.Payload).MessageId));
        Assert.Equal("single"u8.ToArray(), AmqpMessageCodec.DecodeEnvelope(receivedSingle.Payload).Body.DataBytes.ToArray());

        byte[] first = RoutingMessages.Encode(body: "first"u8.ToArray());
        byte[] second = RoutingMessages.Encode(messageId: "existing", body: "second"u8.ToArray());
        fixture.Routing.Publish("events", RoutingMessages.BuildBatch(first, second), AmqpMessageCodec.BatchedMessageFormat);
        List<ReceivedMessage> batchReceived =
            RoutingMessages.Receive(fixture.Routing.GetTopic("events").Subscriptions["all"], 2);
        string firstId = Assert.IsType<string>(batchReceived[0].MessageId);
        Assert.True(Guid.TryParseExact(firstId, "N", out _));
        Assert.NotEqual(singleId, firstId);
        Assert.Equal("existing", batchReceived[1].MessageId);
        Assert.Equal(second, batchReceived[1].Payload);

        byte[] transactional = RoutingMessages.Encode(body: "transactional"u8.ToArray());
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> prepared =
            fixture.Routing.PrepareTransactionalSend("events", transactional);
        Message preparedMessage = prepared.Single(item => item.Queue.Name == "events/Subscriptions/all").Message;
        string preparedId = Assert.IsType<string>(preparedMessage.MessageId);
        Assert.True(Guid.TryParseExact(preparedId, "N", out _));
        Assert.Equal(preparedId,
            Assert.IsType<string>(AmqpMessageCodec.DecodeEnvelope(preparedMessage.Payload).MessageId));
        Assert.All(prepared, item => Assert.Equal(preparedId, item.Message.MessageId));
    }

    private static AmqpSectionSpan FindSection(AmqpEnvelope envelope, AmqpSectionKind kind)
    {
        foreach (AmqpSectionSpan span in envelope.Sections)
        {
            if (span.Kind == kind)
            {
                return span;
            }
        }

        throw new InvalidOperationException($"Missing section {kind}.");
    }

    private static int MessageLengthWithBody(int bodyLength, string? messageId) =>
        MessageWithBody(bodyLength, messageId).Length;

    private static byte[] MessageWithBody(int bodyLength, string? messageId) =>
        AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = messageId is null
                ? null
                : new AmqpProperties { MessageId = messageId, FieldMask = 0x1 },
            Body = AmqpBody.FromData([new byte[bodyLength]]),
        });

    private static byte[] BuildBatch(params byte[][] messages)
    {
        var bytes = new List<byte>();
        foreach (byte[] message in messages)
        {
            bytes.Add(0x00);
            bytes.Add(0x53);
            bytes.Add(0x75);
            if (message.Length <= byte.MaxValue)
            {
                bytes.Add(0xa0);
                bytes.Add((byte)message.Length);
            }
            else
            {
                bytes.Add(0xb0);
                bytes.Add((byte)(message.Length >> 24));
                bytes.Add((byte)(message.Length >> 16));
                bytes.Add((byte)(message.Length >> 8));
                bytes.Add((byte)message.Length);
            }

            bytes.AddRange(message);
        }

        return [.. bytes];
    }
}
