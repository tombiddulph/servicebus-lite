using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class EncodingTests
{
    [Fact]
    public void Management_reply_preserves_typed_correlation_ids_and_map_body()
    {
        var uuid = Guid.Parse("11111111-2222-3333-4444-555555555555");
        (object? Typed, object? Correlation)[] cases =
        [
            ("request-id", "request-id"),
            (42ul, 42ul),
            (uuid, uuid),
            (new byte[] { 1, 2 }, new byte[] { 1, 2 }),
        ];

        foreach ((object? requestId, object? expectedCorrelation) in cases)
        {
            byte[] request = AmqpMessageCodec.Encode(new AmqpMessageContent
            {
                Properties = new AmqpProperties { MessageId = requestId, FieldMask = 0x1 },
                Body = AmqpBody.FromValue("request"),
            });
            var map = new AmqpMap
            {
                [new MapKey("status")] = "ok",
                [new MapKey("code")] = 202,
            };
            byte[] reply = AmqpMessageCodec.EncodeManagementReply(
                request,
                new Dictionary<string, object?> { ["status-code"] = 202, ["status-description"] = "Accepted" },
                map);

            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(reply);
            if (expectedCorrelation is byte[] expectedBytes)
            {
                Assert.Equal(expectedBytes, Assert.IsType<byte[]>(view.CorrelationId));
            }
            else
            {
                Assert.Equal(expectedCorrelation, view.CorrelationId);
            }

            Assert.Equal(202, view.ApplicationProperties!["status-code"]);
            Assert.Equal("Accepted", view.ApplicationProperties["status-description"]);
            AmqpMap body = Assert.IsType<AmqpMap>(view.Body.Value);
            Assert.Equal("ok", body[new MapKey("status")]);
            Assert.Equal(202, body[new MapKey("code")]);
        }
    }

    [Fact]
    public void Management_reply_without_body_matches_cbs_response_shape()
    {
        byte[] request = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = 42ul, FieldMask = 0x1 },
        });
        byte[] reply = AmqpMessageCodec.EncodeManagementReply(
            request,
            new Dictionary<string, object?> { ["status-code"] = 202, ["status-description"] = "Accepted" },
            bodyValue: null,
            includeBody: false);
        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(reply);
        Assert.Equal(42ul, view.CorrelationId);
        Assert.False(view.HasBody);
        Assert.Equal(202, view.ApplicationProperties!["status-code"]);
    }

    [Fact]
    public void Encode_library_message_and_array_values_round_trip()
    {
        using var library = AmqpMessage.Create(new Data { Value = new ArraySegment<byte>([1, 2, 3]) });
        library.Properties.MessageId = "library-id";
        library.Properties.Subject = "library";
        library.ApplicationProperties.Map["value"] = 42;
        byte[] encoded = AmqpMessageCodec.Encode(library);
        var libraryView = AmqpMessageCodec.DecodeEnvelope(encoded);
        Assert.Equal("library-id", libraryView.MessageId);
        Assert.Equal("library", libraryView.Subject);
        Assert.Equal(42, libraryView.ApplicationProperties!["value"]);
        Assert.Equal([1, 2, 3], libraryView.Body.DataBytes.ToArray());

        byte[] content = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            ApplicationProperties = new Dictionary<string, object?>
            {
                ["describedArray"] = new AmqpArray(
                    0x55,
                    new DescribedType(new AmqpSymbol("kind"), 1ul),
                    [(object?)7L, (object?)8L]),
                ["stringArray"] = new AmqpArray(0xb1, null, ["a", "bb"]),
                ["listArray"] = new AmqpArray(0xd0, null, [new List<object?> { 1, "x" }]),
            },
            Body = AmqpBody.FromValue("body"),
        });
        var view = AmqpMessageCodec.DecodeEnvelope(content);
        var described = Assert.IsType<AmqpArray>(view.ApplicationProperties!["describedArray"]);
        Assert.Equal((byte)0x55, described.ElementFormatCode);
        Assert.Equal(1ul, ((DescribedType)described.ElementDescriptor!).Value);
        Assert.Equal([(object?)7L, (object?)8L], described.Items);
        var strings = Assert.IsType<AmqpArray>(view.ApplicationProperties["stringArray"]);
        Assert.Equal(["a", "bb"], strings.Items);
        var lists = Assert.IsType<AmqpArray>(view.ApplicationProperties["listArray"]);
        Assert.Equal([1, "x"], Assert.IsType<List<object?>>(lists.Items[0]));
    }

    [Fact]
    public void Interoperates_with_microsoft_amqp_wire_types()
    {
        var uuid = Guid.Parse("01234567-89ab-cdef-0123-456789abcdef");
        var timestamp = new DateTime(2026, 3, 2, 12, 34, 56, DateTimeKind.Utc);
        using var library = AmqpMessage.Create(new Data { Value = new ArraySegment<byte>([9, 8, 7]) });
        library.Header.Ttl = 1234;
        library.Properties.MessageId = (ArraySegment<byte>)new byte[] { 0, 255 };
        library.Properties.CorrelationId = uuid;
        library.Properties.ContentType = "application/octet-stream";
        library.Properties.Subject = "interop";
        library.Properties.AbsoluteExpiryTime = timestamp.AddMinutes(1);
        library.MessageAnnotations.Map[new AmqpSymbol("x-opt-partition-key")] = "p";
        library.ApplicationProperties.Map["uuid"] = uuid;
        library.ApplicationProperties.Map["timestamp"] = timestamp;
        library.ApplicationProperties.Map["decimal"] = 12.34m;
        library.ApplicationProperties.Map["binary"] = new ArraySegment<byte>([1, 2]);
        byte[] encoded = AmqpMessageCodec.Encode(library);

        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(encoded);
        Assert.Equal(1234u, view.Header!.Ttl);
        Assert.Equal(new byte[] { 0, 255 }, Assert.IsType<byte[]>(view.MessageId));
        Assert.Equal(uuid, view.CorrelationId);
        Assert.Equal("application/octet-stream", view.Properties!.ContentType!.Value.Value);
        Assert.Equal(timestamp.AddMinutes(1), view.Properties.AbsoluteExpiryTime);
        Assert.Equal("p", view.PartitionKey);
        Assert.Equal(uuid, view.ApplicationProperties!["uuid"]);
        Assert.Equal(timestamp, view.ApplicationProperties["timestamp"]);
        Assert.Equal(128, Assert.IsType<AmqpDecimal>(view.ApplicationProperties["decimal"]).Width);
        Assert.Equal(new byte[] { 1, 2 }, Assert.IsType<byte[]>(view.ApplicationProperties["binary"]));

        byte[] ourWire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties
            {
                MessageId = uuid,
                CorrelationId = (byte[])[0, 255],
                ContentType = new AmqpSymbol("text/plain"),
                FieldMask = 0x3f,
            },
            ApplicationProperties = new Dictionary<string, object?> { ["decimal"] = 12.34m },
            Body = AmqpBody.FromValue("x"),
        });
        using var decodedByLibrary = AmqpMessage.CreateAmqpStreamMessage(
            new BufferListStream([new ArraySegment<byte>(ourWire)]),
            payloadInitialized: true);
        decodedByLibrary.Deserialize(SectionFlag.All);
        Assert.Equal(uuid, decodedByLibrary.Properties!.MessageId);
        Assert.Equal(12.34m, decodedByLibrary.ApplicationProperties.Map["decimal"]);
        var libraryCopy = AmqpMessageCodec.Encode(decodedByLibrary);
        Assert.Equal(ourWire, libraryCopy);
    }

    [Fact]
    public void Encode_rejects_content_over_the_size_limit()
    {
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Body = AmqpBody.FromData([new byte[AmqpMessageCodec.MaxMessageSize]]),
        }));
    }

    [Fact]
    public void Encode_rejects_messages_over_the_size_limit()
    {
        using var message = AmqpMessage.Create(
            new Data { Value = new ArraySegment<byte>(new byte[AmqpMessageCodec.MaxMessageSize]) });
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.Encode(message));
    }
}
