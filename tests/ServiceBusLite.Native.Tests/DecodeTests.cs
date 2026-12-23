using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class DecodeTests
{
    private static readonly DateTime Timestamp = new(2026, 3, 2, 12, 34, 56, DateTimeKind.Utc);

    [Theory]
    [InlineData(long.MinValue, -62135596800000L)]
    [InlineData(-62135596800000L, -62135596800000L)]
    [InlineData(-1L, -1L)]
    [InlineData(253402300799999L, 253402300799999L)]
    [InlineData(long.MaxValue, 253402300799999L)]
    public void Signed_timestamp_preserves_utc_millisecond_precision(long wireValue, long expected)
    {
        byte[] wire = [0, 0x53, 0x77, 0x83, 0, 0, 0, 0, 0, 0, 0, 0];
        System.Buffers.Binary.BinaryPrimitives.WriteInt64BigEndian(wire.AsSpan(4), wireValue);
        var timestamp = Assert.IsType<DateTime>(AmqpMessageCodec.DecodeEnvelope(wire).Body.Value);
        Assert.Equal(DateTimeKind.Utc, timestamp.Kind);
        Assert.Equal(DateTimeOffset.FromUnixTimeMilliseconds(expected).UtcDateTime, timestamp);
    }

    [Fact]
    public void Decodes_handwritten_data_message_and_owns_exact_canonical_bytes()
    {
        byte[] wire = [0x00, 0x53, 0x75, 0xa0, 0x03, 0x61, 0x62, 0x63];

        IReadOnlyList<Message> decoded = AmqpMessageCodec.Decode(wire, 0);
        Message message = Assert.Single(decoded);

        Assert.Equal(wire, message.Payload);
        byte[] original = [.. wire];
        wire[5] = (byte)'z';
        Assert.Equal(original, message.Payload);
        Assert.Null(message.MessageId);
        Assert.Null(message.CorrelationId);
        Assert.Null(message.Subject);
        Assert.Empty(message.UserProperties);

        // The public payload accessor is a defensive mutable copy boundary.
        byte[] publicPayload = message.Payload;
        publicPayload[0] = 0xff;
        Assert.Equal(original, message.Payload);
    }

    [Fact]
    public void Decodes_typed_properties_and_annotations_across_all_body_kinds()
    {
        var correlation = Guid.Parse("01234567-89ab-cdef-0123-456789abcdef");
        var content = new AmqpMessageContent
        {
            Header = new AmqpHeader
            {
                Durable = false,
                Priority = 7,
                Ttl = 3000,
                FirstAcquirer = true,
                DeliveryCount = 4,
                FieldMask = 0x1f,
            },
            DeliveryAnnotations = new AmqpAnnotationCollection(
            [
                new(new AmqpSymbol("x-opt-delivery"), new byte[] { 1, 2 }),
            ]),
            MessageAnnotations = new AmqpAnnotationCollection(
            [
                new(new AmqpSymbol("x-opt-partition-key"), "partition-1"),
                new(new AmqpSymbol("x-opt-scheduled-enqueue-time"), Timestamp),
            ]),
            Properties = new AmqpProperties
            {
                MessageId = new byte[] { 0, 255 },
                UserId = [9, 8],
                To = "orders",
                Subject = "created",
                ReplyTo = "replies",
                CorrelationId = correlation,
                ContentType = new AmqpSymbol("application/octet-stream"),
                ContentEncoding = new AmqpSymbol("identity"),
                AbsoluteExpiryTime = Timestamp.AddSeconds(3),
                CreationTime = Timestamp,
                GroupId = "session-1",
                GroupSequence = 0,
                ReplyToGroupId = "reply-session-1",
                FieldMask = 0x1fff,
            },
            ApplicationProperties = new Dictionary<string, object?>
            {
                ["null"] = null,
                ["text"] = "hello",
                ["flag"] = true,
                ["ubyte"] = (byte)7,
                ["ushort"] = (ushort)40,
                ["uint"] = 60u,
                ["ulong"] = ulong.MaxValue,
                ["sbyte"] = (sbyte)-2,
                ["short"] = (short)-30,
                ["int"] = -50,
                ["long"] = long.MaxValue,
                ["float"] = 1.25f,
                ["double"] = 2.5,
                ["bytes"] = new byte[] { 0, 255 },
                ["symbol"] = new AmqpSymbol("sym"),
                ["decimal32"] = new AmqpDecimal([0x25, 0x00, 0x00, 0x65]),
                ["decimal64"] = new AmqpDecimal([0x3a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05]),
                ["decimal128"] = new AmqpDecimal([0x30, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x05]),
                ["timestamp"] = Timestamp,
                ["uuid"] = correlation,
                ["offset"] = new DescribedType(new AmqpSymbol("com.microsoft:datetime-offset"), Timestamp.Ticks),
                ["unknown"] = new DescribedType(42ul, new List<object?> { "value", 3 }),
                ["map"] = new AmqpMap { [new MapKey("key")] = 12L },
                ["list"] = new List<object?> { "value", 3 },
                ["array"] = new AmqpArray(0x52, null, [(object?)1, (object?)2]),
            },
            Body = AmqpBody.FromData([[0, 1, 2], []]),
            Footer = new AmqpAnnotationCollection(
            [
                new(new AmqpSymbol("x-opt-foot"), "end"),
            ]),
        };

        byte[] wire = AmqpMessageCodec.Encode(content);
        AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(wire);
        Assert.Equal(wire, envelope.RawBytes.ToArray());
        Assert.True(envelope.HasHeader);
        Assert.Equal(false, envelope.Header!.Durable);
        Assert.Equal((byte)7, envelope.Header.Priority);
        Assert.Equal(3000u, envelope.Header.Ttl);
        Assert.Equal(true, envelope.Header.FirstAcquirer);
        Assert.Equal(4u, envelope.Header.DeliveryCount);
        Assert.Equal("partition-1", envelope.PartitionKey);
        Assert.Equal(TimeSpan.FromMilliseconds(3000), envelope.TimeToLive);
        Assert.Equal(Timestamp, envelope.MessageAnnotations!["x-opt-scheduled-enqueue-time"]);

        Assert.Equal([0, 255], Assert.IsType<byte[]>(envelope.MessageId));
        Assert.Equal(correlation, envelope.CorrelationId);
        Assert.Equal("orders", envelope.Properties!.To);
        Assert.Equal("created", envelope.Subject);
        Assert.Equal("replies", envelope.Properties.ReplyTo);
        Assert.Equal("application/octet-stream", envelope.Properties.ContentType!.Value.Value);
        Assert.Equal("identity", envelope.Properties.ContentEncoding!.Value.Value);
        Assert.Equal(Timestamp.AddSeconds(3), envelope.Properties.AbsoluteExpiryTime);
        Assert.Equal(Timestamp, envelope.Properties.CreationTime);
        Assert.Equal("session-1", envelope.Properties.GroupId);
        Assert.Equal(0u, envelope.Properties.GroupSequence);
        Assert.Equal("reply-session-1", envelope.Properties.ReplyToGroupId);

        Assert.Equal(AmqpBodyKind.Data, envelope.Body.Kind);
        Assert.Equal(2, envelope.Body.DataSections.Count);
        Assert.Equal([0, 1, 2], envelope.Body.DataSections[0]);
        Assert.Empty(envelope.Body.DataSections[1]);
        Assert.Equal(new byte[] { 0, 1, 2 }, envelope.Body.DataBytes.ToArray());

        var app = envelope.ApplicationProperties!;
        Assert.Null(app["null"]);
        Assert.Equal("hello", app["text"]);
        Assert.Equal(true, app["flag"]);
        Assert.Equal((byte)7, app["ubyte"]);
        Assert.Equal((ushort)40, app["ushort"]);
        Assert.Equal(60u, app["uint"]);
        Assert.Equal(ulong.MaxValue, app["ulong"]);
        Assert.Equal((sbyte)-2, app["sbyte"]);
        Assert.Equal((short)-30, app["short"]);
        Assert.Equal(-50, app["int"]);
        Assert.Equal(long.MaxValue, app["long"]);
        Assert.Equal(1.25f, app["float"]);
        Assert.Equal(2.5d, app["double"]);
        Assert.Equal(new byte[] { 0, 255 }, Assert.IsType<byte[]>(app["bytes"]));
        Assert.Equal(new AmqpSymbol("sym"), app["symbol"]);
        Assert.Equal(32, Assert.IsType<AmqpDecimal>(app["decimal32"]).Width);
        Assert.Equal(64, Assert.IsType<AmqpDecimal>(app["decimal64"]).Width);
        Assert.Equal(128, Assert.IsType<AmqpDecimal>(app["decimal128"]).Width);
        Assert.Equal([0x25, 0x00, 0x00, 0x65], Assert.IsType<AmqpDecimal>(app["decimal32"]).ToArray());
        Assert.Equal(Timestamp, app["timestamp"]);
        Assert.Equal(correlation, app["uuid"]);
        DescribedType offset = Assert.IsType<DescribedType>(app["offset"]);
        Assert.Equal(new AmqpSymbol("com.microsoft:datetime-offset"), offset.Descriptor);
        Assert.Equal(Timestamp.Ticks, offset.Value);
        DescribedType unknown = Assert.IsType<DescribedType>(app["unknown"]);
        Assert.Equal(42ul, unknown.Descriptor);
        Assert.Equal(["value", 3], Assert.IsType<List<object?>>(unknown.Value));
        AmqpMap map = Assert.IsType<AmqpMap>(app["map"]);
        Assert.Equal(12L, map[new MapKey("key")]);
        Assert.Equal(["value", 3], Assert.IsType<List<object?>>(app["list"]));
        AmqpArray array = Assert.IsType<AmqpArray>(app["array"]);
        Assert.Equal((byte)0x52, array.ElementFormatCode);
        Assert.Null(array.ElementDescriptor);
        Assert.Equal([(object?)1u, (object?)2u], array.Items);

        Assert.Equal("end", envelope.Footer!["x-opt-foot"]);
        Assert.Equal("x-opt-delivery", envelope.DeliveryAnnotations!.Entries[0].Key!.ToString());

        Message broker = AmqpMessageCodec.DecodeSingle(wire);
        Assert.Equal(wire, broker.Payload);
        Assert.Equal("AP8=", broker.MessageId);
        Assert.Equal(correlation.ToString(), broker.CorrelationId);
        Assert.Equal("created", broker.Subject);
        Assert.Equal("application/octet-stream", broker.ContentType);
        Assert.Equal("session-1", broker.SessionId);
        Assert.Equal("partition-1", broker.PartitionKey);
        Assert.Equal(TimeSpan.FromMilliseconds(3000), broker.TimeToLive);
        Assert.Equal([0, 255], Assert.IsType<byte[]>(broker.UserProperties["bytes"]));
        Assert.Equal(new AmqpSymbol("sym"), broker.UserProperties["symbol"]);
        Assert.Equal(32, Assert.IsType<AmqpDecimal>(broker.UserProperties["decimal32"]).Width);
    }

    [Fact]
    public void Decodes_all_message_id_types_without_string_coercion_in_typed_view()
    {
        var guid = Guid.Parse("11111111-2222-3333-4444-555555555555");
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
                    FieldMask = 0x3f,
                },
                Body = AmqpBody.FromValue("body"),
            });

            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(wire);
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

            Message broker = AmqpMessageCodec.DecodeSingle(wire);
            Assert.Equal(text, broker.MessageId);
            Assert.Equal(text, broker.CorrelationId);
            Assert.Equal(typed, view.GetSystemProperties()["message-id"]);
            Assert.Equal(text, view.GetRoutingSystemProperties()["MessageId"]);

            using var libraryMessage = AmqpMessage.CreateAmqpStreamMessage(
                new BufferListStream([new ArraySegment<byte>(wire)]),
                payloadInitialized: true);
            libraryMessage.Deserialize(SectionFlag.All);
            Assert.Equal(wire, AmqpMessageCodec.Encode(libraryMessage));
        }
    }

    [Fact]
    public void Decodes_value_sequence_and_absent_body_kinds()
    {
        byte[] valueString = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Body = AmqpBody.FromValue("héllo"),
        });
        AmqpEnvelope stringView = AmqpMessageCodec.DecodeEnvelope(valueString);
        Assert.Equal(AmqpBodyKind.AmqpValue, stringView.Body.Kind);
        Assert.Equal("héllo", stringView.Body.Value);

        byte[] valueNull = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Body = AmqpBody.FromValue(null),
        });
        AmqpEnvelope nullView = AmqpMessageCodec.DecodeEnvelope(valueNull);
        Assert.True(nullView.HasBody);
        Assert.Equal(AmqpBodyKind.AmqpValue, nullView.Body.Kind);
        Assert.Null(nullView.Body.Value);

        byte[] sequence = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Body = AmqpBody.FromSequence(
            [
                [42, "hello"],
                [true],
            ]),
        });
        AmqpEnvelope sequenceView = AmqpMessageCodec.DecodeEnvelope(sequence);
        Assert.Equal(AmqpBodyKind.AmqpSequence, sequenceView.Body.Kind);
        Assert.Equal(2, sequenceView.Body.Sequences.Count);
        Assert.Equal([42, "hello"], sequenceView.Body.Sequences[0]);
        Assert.Equal([true], sequenceView.Body.Sequences[1]);

        byte[] propertiesOnly = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = "no-body", FieldMask = 0 },
        });
        AmqpEnvelope absentView = AmqpMessageCodec.DecodeEnvelope(propertiesOnly);
        Assert.Equal(AmqpBodyKind.None, absentView.Body.Kind);
        Assert.False(absentView.HasBody);
        Assert.Null(absentView.Header);
        Assert.Equal("no-body", propertiesOnly.Length > 0 ? absentView.MessageId : null);
    }

    [Fact]
    public void Null_sections_and_missing_header_defaults_do_not_coerce_fields()
    {
        // Properties section with an encoded null message-id slot followed by a data body.
        byte[] wire =
        [
            0x00, 0x53, 0x73, 0xc0, 0x02, 0x01, 0x40,
            0x00, 0x53, 0x75, 0xa0, 0x01, 0x7a,
        ];

        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(wire);
        Assert.True(view.HasProperties);
        Assert.False(view.Properties!.HasField(0));
        Assert.Null(view.MessageId);
        Assert.DoesNotContain("message-id", view.GetSystemProperties().Keys);
        Assert.Equal(0u, view.GetSystemProperties()["delivery-count"]);
        Assert.Equal([0x7a], view.Body.DataBytes.ToArray());
    }
}
