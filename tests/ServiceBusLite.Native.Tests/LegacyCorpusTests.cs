using System.Collections;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json.Nodes;
using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class LegacyCorpusTests
{
    private static readonly JsonObject Corpus = JsonNode.Parse(File.ReadAllText(
        Path.Combine(AppContext.BaseDirectory, "legacy-corpus.json")))!.AsObject();
    private static readonly JsonArray Cases = Corpus["cases"]!.AsArray();
    private static readonly Dictionary<string, JsonNode> CasesById =
        Cases.ToDictionary(c => c!["id"]!.GetValue<string>(), c => c!);

    public static IEnumerable<object[]> CaseIds()
    {
        Assert.Equal("servicebus-lite/native-legacy-corpus/v1", Corpus["schema"]!.GetValue<string>());
        Assert.Equal(63, Corpus["caseCount"]!.GetValue<int>());
        Assert.Equal(63, Cases.Count);
        return Cases.Select(c => new object[] { c!["id"]!.GetValue<string>() });
    }

    [Theory]
    [MemberData(nameof(CaseIds))]
    public void Corpus_case_matches_codec(string id)
    {
        JsonNode c = CasesById[id];
        string kind = c["kind"]!.GetValue<string>();
        byte[] bytes = ReadBytes(c);
        Assert.Equal(c["length"]!.GetValue<int>(), bytes.Length);
        Assert.Equal(c["sha256"]!.GetValue<string>(), Convert.ToHexString(SHA256.HashData(bytes)).ToLowerInvariant());
        byte[] snapshot = [.. bytes];
        JsonNode expected = c["expected"]!;

        if (kind == "delivery-state")
        {
            // The 7 delivery-state fixtures encode disposition outcomes, not message sections.
            // AmqpMessageCodec is intentionally message-only, so they are inapplicable and rejected.
            Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeEnvelope(bytes));
            Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSingle(bytes));
            Assert.Equal(snapshot, bytes);
            return;
        }

        if (kind == "error" || expected["outcome"]?.GetValue<string>() == "rejected-size")
        {
            Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeEnvelope(bytes));
            Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSingle(bytes));
            return;
        }

        if (kind == "size-boundary")
        {
            Message sized = AmqpMessageCodec.DecodeSingle(bytes);
            Assert.Equal(bytes, sized.Payload);
            AmqpEnvelope sizedView = AmqpMessageCodec.DecodeEnvelope(bytes);
            Assert.Equal(bytes, sizedView.RawBytes.ToArray());
            Assert.Equal(expected["bodyLength"]!.GetValue<int>(), sizedView.Body.DataBytes.Length);
            Assert.Equal(AmqpMessageCodec.MaxMessageSize, expected["limitBytes"]!.GetValue<int>());
            return;
        }

        if (kind == "batch")
        {
            if (expected["outcome"]?.GetValue<string>() == "error")
            {
                Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeBatch(bytes));
                Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.Decode(bytes, AmqpMessageCodec.BatchedMessageFormat));
                return;
            }

            IReadOnlyList<Message> batch = AmqpMessageCodec.DecodeBatch(bytes);
            IReadOnlyList<Message> viaFormat = AmqpMessageCodec.Decode(bytes, AmqpMessageCodec.BatchedMessageFormat);
            byte[][] inner = [.. AmqpMessageCodec.DecodeEnvelope(bytes).Body.DataSections];
            JsonArray messages = expected["messages"]!.AsArray();
            Assert.Equal(messages.Count, batch.Count);
            Assert.Equal(messages.Count, viaFormat.Count);
            Assert.Equal(messages.Count, inner.Length);
            for (int i = 0; i < batch.Count; i++)
            {
                Assert.Equal(inner[i], batch[i].Payload);
                Assert.Equal(inner[i], viaFormat[i].Payload);
                AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(batch[i].Payload);
                Assert.True(JsonNode.DeepEquals(Canonical(envelope), messages[i]),
                    $"{id} batch message {i}: {Canonical(envelope).ToJsonString()}");
                Assert.Equal(AmqpMessageCodec.StringIdentifier(envelope.MessageId), batch[i].MessageId);
            }

            return;
        }

        var messagesDecoded = AmqpMessageCodec.Decode(bytes, AmqpMessageCodec.MessageFormat);
        Message broker = Assert.Single(messagesDecoded);
        Assert.Equal(bytes, broker.Payload);
        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(bytes);
        Assert.Equal(bytes, view.RawBytes.ToArray());
        JsonObject actual = Canonical(view);
        Assert.True(JsonNode.DeepEquals(actual, expected), $"{id}: {actual.ToJsonString()}");
        Assert.True(JsonNode.DeepEquals(actual["properties"]!["message-id"], expected["properties"]!["message-id"]));
        Assert.True(JsonNode.DeepEquals(actual["properties"]!["correlation-id"], expected["properties"]!["correlation-id"]));
        Assert.Equal(AmqpMessageCodec.StringIdentifier(view.MessageId), broker.MessageId);
        Assert.Equal(AmqpMessageCodec.StringIdentifier(view.CorrelationId), broker.CorrelationId);

        AssertSections(c, view, bytes);
        if (c["rewriteOf"] is { } rewriteOf)
        {
            foreach (JsonNode? nameNode in c["unchangedSections"]!.AsArray())
            {
                string name = nameNode!.GetValue<string>();
                Assert.Equal(GroupSections(CasesById[rewriteOf.GetValue<string>()], name), GroupSections(c, name));
            }
        }

        Assert.Equal(snapshot, bytes);
    }

    private static void AssertSections(JsonNode c, AmqpEnvelope view, byte[] bytes)
    {
        JsonArray sections = c["sections"]!.AsArray();
        Assert.Equal(sections.Count, view.Sections.Count);
        var combined = new List<byte>(bytes.Length);
        int offset = 0;
        for (int i = 0; i < sections.Count; i++)
        {
            AmqpSectionSpan span = view.Sections[i];
            Assert.Equal(offset, span.Offset);
            Assert.Equal(sections[i]!["name"]!.GetValue<string>(), SectionName(span.Kind));
            byte[] sectionBytes = view.GetSectionBytes(span).ToArray();
            Assert.Equal(sections[i]!["hex"]!.GetValue<string>(), Convert.ToHexString(sectionBytes).ToLowerInvariant());
            combined.AddRange(sectionBytes);
            offset += span.Length;
        }

        Assert.Equal(bytes.Length, offset);
        Assert.Equal(bytes, combined);
    }

    private static byte[] GroupSections(JsonNode c, string name)
    {
        var result = new List<byte>();
        foreach (JsonNode? section in c["sections"]!.AsArray())
        {
            string sectionName = section!["name"]!.GetValue<string>();
            bool match = name == "body"
                ? sectionName is "data" or "amqp-sequence" or "amqp-value"
                : sectionName == name;
            if (match)
            {
                result.AddRange(Convert.FromHexString(section!["hex"]!.GetValue<string>()));
            }
        }

        return [.. result];
    }

    private static string SectionName(AmqpSectionKind kind) => kind switch
    {
        AmqpSectionKind.Header => "header",
        AmqpSectionKind.DeliveryAnnotations => "delivery-annotations",
        AmqpSectionKind.MessageAnnotations => "message-annotations",
        AmqpSectionKind.Properties => "properties",
        AmqpSectionKind.ApplicationProperties => "application-properties",
        AmqpSectionKind.Data => "data",
        AmqpSectionKind.AmqpSequence => "amqp-sequence",
        AmqpSectionKind.AmqpValue => "amqp-value",
        AmqpSectionKind.Footer => "footer",
        _ => throw new InvalidOperationException(),
    };

    private static JsonObject Canonical(AmqpEnvelope e)
    {
        var header = e.Header;
        bool Has(int bit) => header is not null && header.HasField(bit);
        var properties = new JsonObject();
        string[] names =
        [
            "message-id", "user-id", "to", "subject", "reply-to", "correlation-id", "content-type",
            "content-encoding", "absolute-expiry-time", "creation-time", "group-id", "group-sequence", "reply-to-group-id",
        ];
        object?[] values =
        [
            e.Properties?.MessageId, e.Properties?.UserId, e.Properties?.To, e.Properties?.Subject,
            e.Properties?.ReplyTo, e.Properties?.CorrelationId, e.Properties?.ContentType,
            e.Properties?.ContentEncoding, e.Properties?.AbsoluteExpiryTime, e.Properties?.CreationTime,
            e.Properties?.GroupId, e.Properties?.GroupSequence, e.Properties?.ReplyToGroupId,
        ];
        for (int i = 0; i < names.Length; i++)
        {
            bool present = e.Properties is { } p && p.HasField(i) && values[i] is not null;
            properties[names[i]] = present ? Value(values[i]) : null;
        }

        return new JsonObject
        {
            ["header"] = new JsonObject
            {
                ["durable"] = new JsonObject { ["type"] = "boolean", ["value"] = Has(0) && header!.Durable == true },
                ["priority"] = Scalar("ubyte", (Has(1) ? header!.Priority ?? 4 : 4).ToString(CultureInfo.InvariantCulture)),
                ["ttl"] = Has(2) ? Scalar("uint", header!.Ttl!.Value.ToString(CultureInfo.InvariantCulture)) : null,
                ["firstAcquirer"] = new JsonObject { ["type"] = "boolean", ["value"] = Has(3) && header!.FirstAcquirer == true },
                ["deliveryCount"] = Scalar("uint", (Has(4) ? header!.DeliveryCount ?? 0 : 0).ToString(CultureInfo.InvariantCulture)),
            },
            ["deliveryAnnotations"] = MapOrNull(e.DeliveryAnnotations?.Entries),
            ["messageAnnotations"] = MapOrNull(e.MessageAnnotations?.Entries),
            ["properties"] = properties,
            ["applicationProperties"] = e.ApplicationProperties is { } app
                ? MapValue(app.Select(pair => new KeyValuePair<object?, object?>(pair.Key, pair.Value)))
                : null,
            ["body"] = CanonicalBody(e.Body),
            ["footer"] = MapOrNull(e.Footer?.Entries),
        };
    }

    private static JsonObject CanonicalBody(AmqpBody body)
    {
        if (body.Kind == AmqpBodyKind.None)
        {
            return new JsonObject { ["kind"] = "none" };
        }

        if (body.Kind == AmqpBodyKind.Data)
        {
            var sections = new JsonArray();
            foreach (byte[] section in body.DataSections)
            {
                sections.Add(Convert.ToHexString(section).ToLowerInvariant());
            }

            return new JsonObject { ["kind"] = "data", ["sections"] = sections };
        }

        if (body.Kind == AmqpBodyKind.AmqpSequence)
        {
            var items = new JsonArray();
            foreach (IReadOnlyList<object?> sequence in body.Sequences)
            {
                foreach (object? item in sequence)
                {
                    items.Add(Value(item));
                }
            }

            return new JsonObject { ["kind"] = "amqp-sequence", ["items"] = items };
        }

        return new JsonObject { ["kind"] = "amqp-value", ["value"] = Value(body.Value) };
    }

    private static JsonObject? MapOrNull(IEnumerable<KeyValuePair<object?, object?>>? entries) =>
        entries is null ? null : MapValue(entries);

    private static JsonObject MapValue(IEnumerable<KeyValuePair<object?, object?>> entries)
    {
        var array = new JsonArray();
        foreach (KeyValuePair<object?, object?> entry in entries)
        {
            array.Add(new JsonArray(Value(entry.Key), Value(entry.Value)));
        }

        return new JsonObject { ["type"] = "map", ["entries"] = array };
    }

    private static JsonObject Scalar(string type, string value) =>
        new() { ["type"] = type, ["value"] = value };

    private static JsonObject Value(object? value) => value switch
    {
        null => new JsonObject { ["type"] = "null" },
        bool b => new JsonObject { ["type"] = "boolean", ["value"] = b },
        byte u8 => Scalar("ubyte", u8.ToString(CultureInfo.InvariantCulture)),
        sbyte i8 => Scalar("byte", i8.ToString(CultureInfo.InvariantCulture)),
        ushort u16 => Scalar("ushort", u16.ToString(CultureInfo.InvariantCulture)),
        short i16 => Scalar("short", i16.ToString(CultureInfo.InvariantCulture)),
        uint u32 => Scalar("uint", u32.ToString(CultureInfo.InvariantCulture)),
        int i32 => Scalar("int", i32.ToString(CultureInfo.InvariantCulture)),
        ulong u64 => Scalar("ulong", u64.ToString(CultureInfo.InvariantCulture)),
        long i64 => Scalar("long", i64.ToString(CultureInfo.InvariantCulture)),
        float f => new JsonObject { ["type"] = "float", ["bits"] = "0x" + BitConverter.SingleToUInt32Bits(f).ToString("x8", CultureInfo.InvariantCulture) },
        double d => new JsonObject { ["type"] = "double", ["bits"] = "0x" + BitConverter.DoubleToUInt64Bits(d).ToString("x16", CultureInfo.InvariantCulture) },
        char ch => Scalar("char", ((int)ch).ToString(CultureInfo.InvariantCulture)),
        DateTime dt => Scalar("timestamp", EpochMs(dt).ToString(CultureInfo.InvariantCulture)),
        Guid g => Scalar("uuid", g.ToString("D")),
        byte[] bytes => new JsonObject { ["type"] = "binary", ["hex"] = Convert.ToHexString(bytes).ToLowerInvariant() },
        string s => Scalar("string", s),
        AmqpSymbol symbol => Scalar("symbol", symbol.Value ?? ""),
        AmqpDecimal dec => new JsonObject
        {
            ["type"] = dec.Width switch { 32 => "decimal32", 64 => "decimal64", _ => "decimal128" },
            ["hex"] = Convert.ToHexString(dec.ToArray()).ToLowerInvariant(),
        },
        AmqpMap map => MapValue(map.Select(pair => new KeyValuePair<object?, object?>(pair.Key.Key, pair.Value))),
        DescribedType described => new JsonObject
        {
            ["type"] = "described",
            ["descriptor"] = Value(described.Descriptor),
            ["value"] = Value(described.Value),
        },
        IList list => ListValue(list),
        _ => throw new InvalidOperationException($"Unsupported canonical type {value.GetType().FullName}."),
    };

    private static JsonObject ListValue(IList list)
    {
        var items = new JsonArray();
        foreach (object? item in list)
        {
            items.Add(Value(item));
        }

        return new JsonObject { ["type"] = "list", ["items"] = items };
    }

    private static long EpochMs(DateTime dt)
    {
        DateTime utc = dt.Kind == DateTimeKind.Local ? dt.ToUniversalTime() : DateTime.SpecifyKind(dt, DateTimeKind.Utc);
        return (utc.Ticks - DateTime.UnixEpoch.Ticks) / TimeSpan.TicksPerMillisecond;
    }

    private static byte[] ReadBytes(JsonNode c)
    {
        if (c["hex"] is { } hex)
        {
            return Convert.FromHexString(hex.GetValue<string>());
        }

        // The two size-boundary fixtures omit hex; rebuild the deterministic corpus bytes.
        int n = c["expected"]!["bodyLength"]!.GetValue<int>();
        var bytes = new List<byte>(n + 32);
        bytes.AddRange([0x00, 0x53, 0x73, 0xc0, 0x13, 0x04, 0xa1, 0x0d]);
        bytes.AddRange("size-boundary"u8.ToArray());
        bytes.AddRange([0x40, 0x40, 0x40, 0x00, 0x53, 0x75, 0xb0]);
        bytes.AddRange([(byte)(n >> 24), (byte)(n >> 16), (byte)(n >> 8), (byte)n]);
        for (int i = 0; i < n; i++)
        {
            bytes.Add((byte)(i * 31 + 7));
        }

        return [.. bytes];
    }
}
