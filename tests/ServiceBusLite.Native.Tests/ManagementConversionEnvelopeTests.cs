using System.Globalization;
using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;
using Xunit;
using DeliveryState = ServiceBusLite.Management.DeliveryState;

namespace ServiceBusLite.Native.Tests;

public sealed class ManagementConversionEnvelopeTests
{
    private static readonly DateTimeOffset Enqueued =
        DateTimeOffset.Parse("2026-03-02T12:34:56Z", CultureInfo.InvariantCulture);

    private static readonly MessageSummary Summary = new(
        new(new(EntityKind.Queue, "orders", Guid.NewGuid()), Subqueue.Main, 42),
        DeliveryState.Active, Enqueued, 0, 100);

    [Theory]
    [InlineData(0x75)] // data
    [InlineData(0x76)] // sequence
    [InlineData(0x77)] // value
    public void Projection_stops_at_the_body_descriptor_even_when_there_are_no_application_properties(int descriptor)
    {
        // Deliberately end the prefix before the body constructor. Any attempt to decode it would fail.
        byte[] prefix = [0x00, 0x53, 0x70, 0x45, 0x00, 0x53, (byte)descriptor];
        Assert.Null(AmqpMessageParser.ReadApplicationProperties(prefix));
        Assert.Throws<InvalidDataException>(() => AmqpMessageParser.Parse(prefix));
    }

    [Fact]
    public void Preserves_data_boundaries_and_typed_values_and_fills_missing_summary_fields()
    {
        var correlationId = Guid.NewGuid();
        var message = new AmqpMessageContent
        {
            Header = new AmqpHeader { Durable = false, Ttl = 3000 },
            MessageAnnotations = new AmqpAnnotationCollection(
            [
                new KeyValuePair<object?, object?>(new AmqpSymbol("x-opt-custom"), new byte[] { 128 })
            ]),
            Properties = new AmqpProperties
            {
                MessageId = new byte[] { 0, 255 },
                Subject = "created",
                CorrelationId = correlationId,
                ContentType = new AmqpSymbol("application/octet-stream"),
                CreationTime = Enqueued.UtcDateTime,
                GroupSequence = 0
            },
            ApplicationProperties = new Dictionary<string, object?>
            {
                ["null"] = null,
                ["bytes"] = new byte[] { 0, 255 },
                ["large"] = long.MaxValue,
                ["when"] = Enqueued.UtcDateTime,
                ["amount"] = 12.25d,
                ["flag"] = true,
                ["offset"] = new DescribedType(new AmqpSymbol("com.microsoft:datetime-offset"), Enqueued.UtcTicks)
            },
            Body = AmqpBody.FromData([[0, 255], [], [128]])
        };

        var expiry = Enqueued.AddSeconds(3);
        var detail = ManagementEnvelope.Decode(Summary with { ExpiresAt = expiry },
            Snapshot(AmqpMessageCodec.Encode(message)) with { ExpiresAt = expiry });

        Assert.Equal("data", detail.BodyKind);
        Assert.Equal([2, 0, 1], detail.DataSectionLengths);
        Assert.Equal(new byte[] { 0, 255, 128 }, detail.Body.ToArray());
        Assert.Equal("AP8=", detail.Summary.MessageId);
        Assert.Equal(correlationId.ToString(), detail.Summary.CorrelationId);
        Assert.Equal("application/octet-stream", detail.Summary.ContentType);
        Assert.Equal("created", detail.Summary.Subject);
        var system = detail.SystemProperties;
        Assert.Equal(new PropertyValue("binary", "AP8="), system["message-id"]);
        Assert.Equal(new PropertyValue("uuid", correlationId.ToString()), system["correlation-id"]);
        Assert.Equal(new PropertyValue("symbol", "application/octet-stream"), system["content-type"]);
        Assert.Equal(new PropertyValue("timestamp", "2026-03-02T12:34:56.0000000Z"), system["creation-time"]);
        Assert.Equal(new PropertyValue("uint", "0"), system["group-sequence"]);
        Assert.Equal(new PropertyValue("boolean", "false"), system["durable"]);
        Assert.Equal(new PropertyValue("uint", "3000"), system["ttl"]);
        Assert.DoesNotContain("priority", system.Keys);
        Assert.Equal(new PropertyValue("timestamp", "2026-03-02T12:34:59.0000000Z"), system["absolute-expiry-time"]);
        var app = detail.ApplicationProperties;
        Assert.Equal(new PropertyValue("null", null), app["null"]);
        Assert.DoesNotContain("missing", app.Keys);
        Assert.Equal(new PropertyValue("binary", "AP8="), app["bytes"]);
        Assert.Equal(new PropertyValue("long", "9223372036854775807"), app["large"]);
        Assert.Equal(new PropertyValue("double", "12.25"), app["amount"]);
        Assert.Equal(new PropertyValue("boolean", "true"), app["flag"]);
        Assert.Equal(system["creation-time"], app["when"]);
        Assert.Equal(new PropertyValue("com.microsoft:datetime-offset", "2026-03-02T12:34:56.0000000+00:00"), app["offset"]);
        Assert.Equal(new PropertyValue("binary", "gA=="), detail.Annotations["x-opt-custom"]);
    }

    [Fact]
    public void Uses_peek_metadata_for_locked_dead_letters_without_exposing_settlement_tokens()
    {
        var message = new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = "wire" },
            DeliveryAnnotations = new AmqpAnnotationCollection(
            [
                new KeyValuePair<object?, object?>(new AmqpSymbol("lock-token"), "secret")
            ]),
            MessageAnnotations = new AmqpAnnotationCollection(
            [
                new KeyValuePair<object?, object?>(new AmqpSymbol("x-opt-lock-token"), "secret")
            ]),
            Body = AmqpBody.FromData([[42]])
        };
        var row = Snapshot(AmqpMessageCodec.Encode(message)) with
        {
            State = MessageState.Locked,
            DeliveryCount = 3,
            LockedUntil = Enqueued.AddSeconds(30),
            DeadLetterReason = "rejected",
            DeadLetterDescription = "bad order",
            ExpiresAt = Enqueued.AddMinutes(1)
        };
        var summary = Summary with
        {
            Key = Summary.Key with { Subqueue = Subqueue.DeadLetter },
            MessageId = "stored",
            State = DeliveryState.Locked,
            LockedUntil = row.LockedUntil,
            DeliveryCount = 3,
            DeadLetterReason = row.DeadLetterReason,
            ExpiresAt = row.ExpiresAt
        };
        var detail = ManagementEnvelope.Decode(summary, row);

        Assert.Equal(summary, detail.Summary);
        Assert.Equal("wire", detail.SystemProperties["message-id"].Value);
        Assert.Equal(new PropertyValue("uint", "2"), detail.SystemProperties["delivery-count"]);
        Assert.DoesNotContain("absolute-expiry-time", detail.SystemProperties.Keys);
        Assert.Equal(new PropertyValue("long", "42"), detail.Annotations["x-opt-sequence-number"]);
        Assert.Equal(new PropertyValue("timestamp", "2026-03-02T12:34:56.0000000Z"),
            detail.Annotations["x-opt-enqueued-time"]);
        Assert.Equal(new PropertyValue("timestamp", "2026-03-02T12:35:26.0000000Z"),
            detail.Annotations["x-opt-locked-until"]);
        Assert.Equal("rejected", detail.ApplicationProperties["DeadLetterReason"].Value);
        Assert.Equal("bad order", detail.ApplicationProperties["DeadLetterErrorDescription"].Value);
        Assert.Equal("bad order", detail.DeadLetterDescription);
        Assert.Equal(new byte[] { 42 }, detail.Body.ToArray());
        Assert.Equal([1], detail.DataSectionLengths);
        Assert.DoesNotContain("secret", System.Text.Json.JsonSerializer.Serialize(detail));
    }

    [Fact]
    public void Maps_all_typed_values_including_collections_and_described_types()
    {
        var message = new AmqpMessageContent
        {
            ApplicationProperties = new Dictionary<string, object?>
            {
                ["symbol"] = new AmqpSymbol("sym"),
                ["char"] = 'x',
                ["sbyte"] = (sbyte)-2,
                ["ubyte"] = (byte)7,
                ["short"] = (short)-30,
                ["ushort"] = (ushort)40,
                ["int"] = -50,
                ["uint"] = 60u,
                ["long"] = -70L,
                ["ulong"] = 80ul,
                ["float"] = 1.25f,
                ["double"] = 2.5d,
                ["uuid"] = Guid.Parse("01234567-89ab-cdef-0123-456789abcdef"),
                ["dec32"] = new AmqpDecimal([1, 2, 3, 4]),
                ["map"] = new AmqpMap { [new MapKey("k")] = 12L },
                ["array"] = new AmqpArray(0x52, null, [(object?)1, (object?)2]),
                ["list"] = new List<object?> { "value", 3 },
                ["unknown"] = new DescribedType(42ul, new List<object?> { "value", 3 })
            },
            Body = AmqpBody.FromValue("value")
        };
        var detail = ManagementEnvelope.Decode(Summary, Snapshot(AmqpMessageCodec.Encode(message)));

        var app = detail.ApplicationProperties;
        Assert.Equal(new PropertyValue("symbol", "sym"), app["symbol"]);
        Assert.Equal(new PropertyValue("char", "x"), app["char"]);
        Assert.Equal(new PropertyValue("byte", "-2"), app["sbyte"]);
        Assert.Equal(new PropertyValue("ubyte", "7"), app["ubyte"]);
        Assert.Equal(new PropertyValue("short", "-30"), app["short"]);
        Assert.Equal(new PropertyValue("ushort", "40"), app["ushort"]);
        Assert.Equal(new PropertyValue("int", "-50"), app["int"]);
        Assert.Equal(new PropertyValue("uint", "60"), app["uint"]);
        Assert.Equal(new PropertyValue("long", "-70"), app["long"]);
        Assert.Equal(new PropertyValue("ulong", "80"), app["ulong"]);
        Assert.Equal(new PropertyValue("float", "1.25"), app["float"]);
        Assert.Equal(new PropertyValue("double", "2.5"), app["double"]);
        Assert.Equal(new PropertyValue("uuid", "01234567-89ab-cdef-0123-456789abcdef"), app["uuid"]);
        Assert.Equal(new PropertyValue("decimal32", Convert.ToBase64String([1, 2, 3, 4])), app["dec32"]);
        Assert.Equal("map", app["map"].Type);
        Assert.Equal("array", app["array"].Type);
        Assert.Equal("list", app["list"].Type);
        Assert.Equal("42", app["unknown"].Type);

        var map = Assert.IsType<AmqpMap>(new AmqpDecoder(Convert.FromBase64String(app["map"].Value!)).ReadValue());
        Assert.Equal(12L, map[new MapKey("k")]);
        var array = Assert.IsType<AmqpArray>(new AmqpDecoder(Convert.FromBase64String(app["array"].Value!)).ReadValue());
        Assert.Equal([(object?)1u, (object?)2u], array.Items);
        Assert.Equal(["value", 3],
            Assert.IsType<List<object?>>(new AmqpDecoder(Convert.FromBase64String(app["list"].Value!)).ReadValue()));
        Assert.Equal(["value", 3],
            Assert.IsType<List<object?>>(new AmqpDecoder(Convert.FromBase64String(app["unknown"].Value!)).ReadValue()));
    }

    [Fact]
    public void Distinguishes_value_bodies_from_data_sections()
    {
        var detail = ManagementEnvelope.Decode(Summary,
            Snapshot(AmqpMessageCodec.Encode(new AmqpMessageContent { Body = AmqpBody.FromValue("héllo") })));
        Assert.Equal("value:string", detail.BodyKind);
        Assert.Equal("héllo"u8.ToArray(), detail.Body.ToArray());
        Assert.Null(detail.DataSectionLengths);

        detail = ManagementEnvelope.Decode(Summary,
            Snapshot(AmqpMessageCodec.Encode(new AmqpMessageContent { Body = AmqpBody.FromValue(new byte[] { 0, 255 }) })));
        Assert.Equal("value:binary", detail.BodyKind);
        Assert.Equal(new byte[] { 0, 255 }, detail.Body.ToArray());

        detail = ManagementEnvelope.Decode(Summary,
            Snapshot(AmqpMessageCodec.Encode(new AmqpMessageContent { Body = AmqpBody.FromValue(null) })));
        Assert.Equal("value", detail.BodyKind);
        Assert.Equal(new byte[] { 0x40 }, detail.Body.ToArray());

        detail = ManagementEnvelope.Decode(Summary,
            Snapshot(AmqpMessageCodec.Encode(new AmqpMessageContent
            {
                Body = AmqpBody.FromSequence([[42, "hello"]])
            })));
        Assert.Equal("sequence", detail.BodyKind);
        var body = detail.Body.ToArray();
        Assert.Equal([42, "hello"], Assert.IsType<List<object?>>(new AmqpDecoder(body).ReadValue()));

        detail = ManagementEnvelope.Decode(Summary,
            Snapshot(AmqpMessageCodec.Encode(new AmqpMessageContent
            {
                Body = AmqpBody.FromSequence([[42], [43, "last"]])
            })));
        Assert.Equal("sequence", detail.BodyKind);
        Assert.Equal([43, "last"],
            Assert.IsType<List<object?>>(new AmqpDecoder(detail.Body.ToArray()).ReadValue()));

        detail = ManagementEnvelope.Decode(Summary, Snapshot(AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = "no-body" }
        })));
        Assert.Equal("none", detail.BodyKind);
        Assert.True(detail.Body.IsEmpty);
        Assert.Null(detail.DataSectionLengths);
    }

    [Fact]
    public void Exposes_dead_letter_source_only_when_annotation_is_a_string()
    {
        var forwarded = new AmqpMessageContent
        {
            MessageAnnotations = new AmqpAnnotationCollection(
            [
                new KeyValuePair<object?, object?>(
                    new AmqpSymbol(AmqpMessageCodec.DeadLetterSourceAnnotation),
                    "events/Subscriptions/workers")
            ]),
            Body = AmqpBody.FromData([[1]])
        };
        var detail = ManagementEnvelope.Decode(Summary, Snapshot(AmqpMessageCodec.Encode(forwarded)));
        Assert.Equal("events/Subscriptions/workers", detail.DeadLetterSource);
        Assert.Equal(new PropertyValue("string", "events/Subscriptions/workers"),
            detail.Annotations[AmqpMessageCodec.DeadLetterSourceAnnotation]);

        var plain = ManagementEnvelope.Decode(Summary,
            Snapshot(AmqpMessageCodec.Encode(new AmqpMessageContent { Body = AmqpBody.FromData([[1]]) })));
        Assert.Null(plain.DeadLetterSource);

        var nonString = new AmqpMessageContent
        {
            MessageAnnotations = new AmqpAnnotationCollection(
            [
                new KeyValuePair<object?, object?>(
                    new AmqpSymbol(AmqpMessageCodec.DeadLetterSourceAnnotation),
                    123)
            ]),
            Body = AmqpBody.FromData([[1]])
        };
        Assert.Null(ManagementEnvelope.Decode(Summary, Snapshot(AmqpMessageCodec.Encode(nonString))).DeadLetterSource);
    }

    [Fact]
    public void Missing_or_corrupt_envelopes_fail_with_a_safe_error()
    {
        foreach (var payload in new byte[]?[]
        {
            null, [], [0], "secret"u8.ToArray(), [0, 83, 117, 160, 4, 1]
        })
        {
            var error = Assert.Throws<ManagementException>(() => ManagementEnvelope.Decode(Summary, Snapshot(payload)));
            Assert.Equal(ManagementError.Unavailable, error.Error);
            Assert.DoesNotContain("secret", error.Message);
            Assert.Null(error.InnerException);
        }
    }

    private static MessageSnapshot Snapshot(byte[]? payload) =>
        new(42, MessageState.Active, 0, Enqueued, null, null, null,
            payload?.Length ?? 0, payload, null, null, null, null);
}
