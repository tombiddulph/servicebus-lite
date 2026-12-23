using Amqp;
using Amqp.Framing;
using Amqp.Types;
using ServiceBusLite.Management;
using Xunit;
using DeliveryState = ServiceBusLite.Management.DeliveryState;

namespace ServiceBusLite.Conformance;

public sealed class ManagementEnvelopeTests
{
    private static readonly DateTimeOffset Enqueued = DateTimeOffset.Parse("2026-03-02T12:34:56Z", System.Globalization.CultureInfo.InvariantCulture);
    private static readonly MessageSummary Summary = new(
        new(new(EntityKind.Queue, "orders", Guid.NewGuid()), Subqueue.Main, 42),
        DeliveryState.Active, Enqueued, 0, 100);

    [Fact]
    public void Preserves_data_boundaries_and_typed_values_and_fills_missing_summary_fields()
    {
        var correlationId = Guid.NewGuid();
        var sections = new DataList();
        sections.Add(new Data { Binary = [0, 255] });
        sections.Add(new Data { Binary = [] });
        sections.Add(new Data { Binary = [128] });
        using var message = new Message
        {
            BodySection = sections,
            Header = new Header { Durable = false, Ttl = 3000 },
            Properties = new Properties
            {
                ContentType = "application/octet-stream", Subject = "created",
                CreationTime = Enqueued.UtcDateTime, GroupSequence = 0
            },
            ApplicationProperties = new ApplicationProperties
            {
                ["null"] = null, ["bytes"] = new byte[] { 0, 255 }, ["large"] = long.MaxValue,
                ["when"] = Enqueued.UtcDateTime, ["amount"] = 12.25, ["flag"] = true,
                ["offset"] = new DescribedValue(new Symbol("com.microsoft:datetime-offset"), Enqueued.UtcTicks)
            },
            MessageAnnotations = new MessageAnnotations { [new Symbol("x-opt-custom")] = new byte[] { 128 } }
        };
        message.Properties.SetMessageId(new byte[] { 0, 255 });
        message.Properties.SetCorrelationId(correlationId);
        var expiry = Enqueued.AddSeconds(3);
        var detail = ManagementEnvelope.Decode(Summary with { ExpiresAt = expiry },
            Snapshot(Encode(message)) with { ExpiresAt = expiry });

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
        using var message = new Message
        {
            Properties = new Properties { MessageId = "wire" },
            BodySection = new Data { Binary = [42] },
            MessageAnnotations = new MessageAnnotations { [new Symbol("x-opt-lock-token")] = "secret" },
            DeliveryAnnotations = new DeliveryAnnotations { [new Symbol("lock-token")] = "secret" }
        };
        var row = Snapshot(Encode(message)) with
        {
            State = Broker.MessageState.Locked, DeliveryCount = 3, LockedUntil = Enqueued.AddSeconds(30),
            DeadLetterReason = "rejected", DeadLetterDescription = "bad order", ExpiresAt = Enqueued.AddMinutes(1)
        };
        var summary = Summary with
        {
            Key = Summary.Key with { Subqueue = Subqueue.DeadLetter }, MessageId = "stored",
            State = DeliveryState.Locked, LockedUntil = row.LockedUntil, DeliveryCount = 3,
            DeadLetterReason = row.DeadLetterReason, ExpiresAt = row.ExpiresAt
        };
        var detail = ManagementEnvelope.Decode(summary, row);

        Assert.Equal(summary, detail.Summary);
        Assert.Equal("wire", detail.SystemProperties["message-id"].Value);
        Assert.Equal(new PropertyValue("uint", "2"), detail.SystemProperties["delivery-count"]);
        Assert.DoesNotContain("absolute-expiry-time", detail.SystemProperties.Keys);
        Assert.Equal(new PropertyValue("long", "42"), detail.Annotations["x-opt-sequence-number"]);
        Assert.Equal(new PropertyValue("timestamp", "2026-03-02T12:34:56.0000000Z"), detail.Annotations["x-opt-enqueued-time"]);
        Assert.Equal(new PropertyValue("timestamp", "2026-03-02T12:35:26.0000000Z"), detail.Annotations["x-opt-locked-until"]);
        Assert.Equal("rejected", detail.ApplicationProperties["DeadLetterReason"].Value);
        Assert.Equal("bad order", detail.ApplicationProperties["DeadLetterErrorDescription"].Value);
        Assert.Equal("bad order", detail.DeadLetterDescription);
        Assert.Equal(new byte[] { 42 }, detail.Body.ToArray());
        Assert.Equal([1], detail.DataSectionLengths);
        Assert.DoesNotContain("secret", System.Text.Json.JsonSerializer.Serialize(detail));
    }

    [Fact]
    public void Distinguishes_value_bodies_from_data_sections()
    {
        using var message = new Message("héllo");
        var detail = ManagementEnvelope.Decode(Summary, Snapshot(Encode(message)));
        Assert.Equal("value:string", detail.BodyKind);
        Assert.Equal("héllo"u8.ToArray(), detail.Body.ToArray());
        Assert.Null(detail.DataSectionLengths);

        message.BodySection = new AmqpValue { Value = new byte[] { 0, 255 } };
        detail = ManagementEnvelope.Decode(Summary, Snapshot(Encode(message)));
        Assert.Equal("value:binary", detail.BodyKind);
        Assert.Equal(new byte[] { 0, 255 }, detail.Body.ToArray());

        message.BodySection = new AmqpValue { Value = null };
        detail = ManagementEnvelope.Decode(Summary, Snapshot(Encode(message)));
        Assert.Equal("value", detail.BodyKind);
        Assert.Equal(new byte[] { 0x40 }, detail.Body.ToArray());

        message.BodySection = new AmqpSequence { List = new List<object> { 42, "hello" } };
        detail = ManagementEnvelope.Decode(Summary, Snapshot(Encode(message)));
        Assert.Equal("sequence", detail.BodyKind);
        var body = detail.Body.ToArray();
        var items = Encoder.ReadObject(new ByteBuffer(body, 0, body.Length, body.Length));
        Assert.Equal([42, "hello"], Assert.IsAssignableFrom<IEnumerable<object>>(items));
    }

    [Fact]
    public void Missing_or_corrupt_envelopes_fail_with_a_safe_error()
    {
        foreach (var payload in new byte[]?[] { null, [], [0], "secret"u8.ToArray(), [0, 83, 117, 160, 4, 1] })
        {
            var error = Assert.Throws<ManagementException>(() => ManagementEnvelope.Decode(Summary, Snapshot(payload)));
            Assert.Equal(ManagementError.Unavailable, error.Error);
            Assert.DoesNotContain("secret", error.Message);
            Assert.Null(error.InnerException);
        }
    }

    private static Broker.MessageSnapshot Snapshot(byte[]? payload) =>
        new(42, Broker.MessageState.Active, 0, Enqueued, null, null, null,
            payload?.Length ?? 0, payload, null, null, null, null);

    private static byte[] Encode(Message message)
    {
        var buffer = message.Encode();
        return buffer.Buffer.AsSpan(buffer.Offset, buffer.Length).ToArray();
    }
}
