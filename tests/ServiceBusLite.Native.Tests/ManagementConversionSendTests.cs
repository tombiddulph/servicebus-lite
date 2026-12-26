using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ManagementConversionSendTests
{
    private static readonly EntityId Queue =
        new(EntityKind.Queue, "orders", Guid.NewGuid());

    [Fact]
    public void Creates_send_ready_broker_message_with_owned_encoded_bytes_and_typed_properties()
    {
        var body = new byte[] { 0, 255, 1 };
        var due = new DateTimeOffset(2026, 5, 2, 12, 0, 0, TimeSpan.Zero).AddTicks(12345);
        var request = new SendRequest(
            Queue,
            body,
            new Dictionary<string, PropertyValue>
            {
                ["long"] = new("long", "9007199254740993"),
                ["flag"] = new("boolean", "true"),
                ["null"] = new("null", null),
                ["bytes"] = new("binary", "AP8="),
                ["symbol"] = new("symbol", "sym"),
                ["char"] = new("char", "x"),
                ["byte"] = new("byte", "-2"),
                ["ubyte"] = new("ubyte", "7"),
                ["short"] = new("short", "-30"),
                ["ushort"] = new("ushort", "40"),
                ["int"] = new("int", "-50"),
                ["uint"] = new("uint", "60"),
                ["ulong"] = new("ulong", "80"),
                ["float"] = new("float", "1.25"),
                ["double"] = new("double", "2.5"),
                ["uuid"] = new("uuid", "01234567-89ab-cdef-0123-456789abcdef"),
                ["dec32"] = new("decimal32", "AQIDBA=="),
                ["dec64"] = new("decimal64", "AQIDBAUGBwg="),
                ["dec128"] = new("decimal128", "AQIDBAUGBwgJCgsMDQ4PEA=="),
                ["time"] = new("timestamp", "2026-05-02T12:00:00Z"),
                ["offset"] = new("com.microsoft:datetime-offset", "2026-05-02T12:00:00Z"),
                ["DeadLetterReason"] = new("string", "skipped"),
                ["DeadLetterErrorDescription"] = new("string", "skipped")
            },
            MessageId: "m1",
            CorrelationId: "c1",
            Subject: "created",
            ContentType: "application/octet-stream",
            ReplyTo: "responses",
            TimeToLive: TimeSpan.FromMinutes(5),
            ScheduledFor: due,
            SessionId: "session-1",
            ReplyToSessionId: "reply-session-1");

        var message = ManagementSend.Create(request);
        body[0] = 99;

        Assert.Equal("m1", message.MessageId);
        Assert.Equal("c1", message.CorrelationId);
        Assert.Equal("created", message.Subject);
        Assert.Equal("application/octet-stream", message.ContentType);
        Assert.Equal(TimeSpan.FromMinutes(5), message.TimeToLive);
        Assert.Equal(9_007_199_254_740_993L, message.UserProperties["long"]);
        Assert.Equal(true, message.UserProperties["flag"]);
        Assert.Null(message.UserProperties["null"]);
        Assert.Equal(new byte[] { 0, 255 }, Assert.IsType<byte[]>(message.UserProperties["bytes"]));
        Assert.False(message.UserProperties.ContainsKey("DeadLetterReason"));
        Assert.False(message.UserProperties.ContainsKey("DeadLetterErrorDescription"));

        byte[] payload = message.Payload;
        Assert.Equal(new byte[] { 0, 255, 1 }, AmqpMessageCodec.DecodeEnvelope(payload).Body.DataBytes.ToArray());
        payload[0] = 0x41;
        Assert.Equal(new byte[] { 0, 255, 1 }, AmqpMessageCodec.DecodeEnvelope(message.Payload).Body.DataBytes.ToArray());

        var envelope = AmqpMessageCodec.DecodeEnvelope(message.Payload);
        Assert.Equal("m1", envelope.MessageId);
        Assert.Equal("c1", envelope.CorrelationId);
        Assert.Equal("created", envelope.Subject);
        Assert.Equal("application/octet-stream", envelope.ContentType);
        Assert.Equal("responses", envelope.Properties!.ReplyTo);
        Assert.Equal("session-1", envelope.Properties.GroupId);
        Assert.Equal("reply-session-1", envelope.Properties.ReplyToGroupId);
        Assert.Equal("session-1", message.SessionId);
        Assert.Equal(300_000u, envelope.Header!.Ttl);
        Assert.Equal(
            DateTimeOffset.FromUnixTimeMilliseconds(due.ToUnixTimeMilliseconds()).UtcDateTime,
            envelope.MessageAnnotations!["x-opt-scheduled-enqueue-time"]);

        var app = envelope.ApplicationProperties!;
        Assert.Equal(new AmqpSymbol("sym"), app["symbol"]);
        Assert.Equal('x', app["char"]);
        Assert.Equal((sbyte)-2, app["byte"]);
        Assert.Equal((byte)7, app["ubyte"]);
        Assert.Equal((short)-30, app["short"]);
        Assert.Equal((ushort)40, app["ushort"]);
        Assert.Equal(-50, app["int"]);
        Assert.Equal(60u, app["uint"]);
        Assert.Equal(80ul, app["ulong"]);
        Assert.Equal(1.25f, app["float"]);
        Assert.Equal(2.5d, app["double"]);
        Assert.Equal(Guid.Parse("01234567-89ab-cdef-0123-456789abcdef"), app["uuid"]);
        Assert.Equal(new byte[] { 1, 2, 3, 4 }, Assert.IsType<AmqpDecimal>(app["dec32"]).ToArray());
        Assert.Equal(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 }, Assert.IsType<AmqpDecimal>(app["dec64"]).ToArray());
        Assert.Equal(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 },
            Assert.IsType<AmqpDecimal>(app["dec128"]).ToArray());
        Assert.Equal(new DateTime(2026, 5, 2, 12, 0, 0, DateTimeKind.Utc), app["time"]);
        var offset = Assert.IsType<DescribedType>(app["offset"]);
        Assert.Equal(new AmqpSymbol("com.microsoft:datetime-offset"), offset.Descriptor);
        Assert.Equal(new DateTime(2026, 5, 2, 12, 0, 0, DateTimeKind.Utc).Ticks, offset.Value);
    }

    [Fact]
    public void Generates_a_distinct_message_id_when_absent_and_round_trips_into_message_detail()
    {
        var request = new SendRequest(Queue, "payload"u8.ToArray(), CorrelationId: "c1", Subject: "subject",
            ContentType: "text/plain", TimeToLive: TimeSpan.FromSeconds(2), SessionId: "session-1",
            ReplyToSessionId: "reply-session-1");

        var first = ManagementSend.Create(request);
        var second = ManagementSend.Create(request);

        Assert.False(string.IsNullOrWhiteSpace(first.MessageId));
        Assert.NotEqual(first.MessageId, second.MessageId);
        var envelope = AmqpMessageCodec.DecodeEnvelope(first.Payload);
        Assert.Equal(first.MessageId, envelope.MessageId);

        var enqueued = new DateTimeOffset(2026, 5, 2, 12, 0, 0, TimeSpan.Zero);
        var row = new MessageSnapshot(7, MessageState.Active, 1, enqueued, enqueued.AddSeconds(2),
            null, null, first.Payload.Length, first.Payload, null, null, null, null);
        var summary = new MessageSummary(
            new(new(EntityKind.Queue, "orders", Queue.InstanceId), Subqueue.Main, 7),
            DeliveryState.Active, enqueued, 1, first.Payload.Length);
        var detail = ManagementEnvelope.Decode(summary, row);

        Assert.Equal(first.MessageId, detail.Summary.MessageId);
        Assert.Equal("c1", detail.Summary.CorrelationId);
        Assert.Equal("subject", detail.Summary.Subject);
        Assert.Equal("text/plain", detail.Summary.ContentType);
        Assert.Equal("payload"u8.ToArray(), detail.Body.ToArray());
        Assert.Equal(new PropertyValue("uint", "2000"), detail.SystemProperties["ttl"]);
        Assert.Equal(new PropertyValue("string", "session-1"), detail.SystemProperties["group-id"]);
        Assert.Equal(new PropertyValue("string", "reply-session-1"), detail.SystemProperties["reply-to-group-id"]);
        Assert.Equal(TimeSpan.FromSeconds(2), first.TimeToLive);
    }

    [Fact]
    public void Invalid_fields_properties_and_oversized_bodies_are_rejected()
    {
        var request = new SendRequest(Queue, default);
        foreach (var invalid in new[]
        {
            request with { Destination = Queue with { Kind = EntityKind.Subscription, Topic = "events" } },
            request with { Destination = Queue with { Kind = (EntityKind)42 } },
            request with { Body = new byte[256 * 1024 - 1] },
            request with { MessageId = " " },
            request with { MessageId = new string('x', 129) },
            request with { SessionId = "" },
            request with { SessionId = " " },
            request with { SessionId = new string('x', 129) },
            request with { ReplyToSessionId = "" },
            request with { ReplyToSessionId = " " },
            request with { ReplyToSessionId = new string('x', 129) },
            request with { ContentType = "" },
            request with { ContentType = "bad\nvalue" },
            request with { TimeToLive = TimeSpan.Zero },
            request with { TimeToLive = TimeSpan.FromTicks(1) },
            request with { TimeToLive = TimeSpan.FromMilliseconds(uint.MaxValue) },
            request with { ScheduledFor = DateTimeOffset.UtcNow.AddHours(1).ToOffset(TimeSpan.FromHours(1)) }
        })
        {
            ExpectInvalid(() => ManagementSend.Create(invalid));
        }

        foreach (var value in new PropertyValue[]
        {
            new("other", "text"), new("null", "text"), new("string", null), new("int", "1.2"),
            new("byte", "128"), new("double", "1e500"), new("binary", "bad"), new("timestamp", "now"),
            new("decimal32", "AQ=="), new("symbol", "non-ascii\u00e9"),
            new("char", "ab"), new("char", "\ud800"), new("com.microsoft:datetime-offset", "now"),
            null!
        })
        {
            ExpectInvalid(() => ManagementSend.Create(request with
            {
                ApplicationProperties = new Dictionary<string, PropertyValue> { ["property"] = value }
            }));
        }

        ExpectInvalid(() => ManagementSend.Create(request with
        {
            ApplicationProperties = new Dictionary<string, PropertyValue> { [" "] = new("string", "x") }
        }));
        Assert.Throws<ManagementException>(() => ManagementSend.Create(null!));
    }

    [Fact]
    public void Accepts_boundary_ttl_and_skips_reserved_dead_letter_properties()
    {
        foreach (var ttl in new[]
        {
            TimeSpan.FromMilliseconds(1),
            TimeSpan.FromMilliseconds(uint.MaxValue - 1)
        })
        {
            var message = ManagementSend.Create(new SendRequest(Queue, default, TimeToLive: ttl));
            Assert.Equal(ttl, message.TimeToLive);
            Assert.Equal((uint)ttl.TotalMilliseconds, AmqpMessageCodec.DecodeEnvelope(message.Payload).Header!.Ttl);
        }

        var copy = ManagementSend.Create(new SendRequest(
            Queue,
            "x"u8.ToArray(),
            new Dictionary<string, PropertyValue>
            {
                ["DeadLetterReason"] = new("string", "rejected"),
                ["DeadLetterErrorDescription"] = new("string", "bad"),
                ["region"] = new("string", "west")
            }));
        var app = AmqpMessageCodec.DecodeEnvelope(copy.Payload).ApplicationProperties!;
        Assert.Equal(["region"], app.Keys);
    }

    private static void ExpectInvalid(Action action)
    {
        var error = Assert.Throws<ManagementException>(action);
        Assert.Equal(ManagementError.InvalidRequest, error.Error);
    }
}
