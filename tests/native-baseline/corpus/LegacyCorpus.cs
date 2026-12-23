#:package AMQPNetLite@2.5.5
#:property Nullable=enable
#:property ImplicitUsings=enable

// Generates and verifies the synthetic legacy AMQP 1.0 wire corpus (see README.md).
// Usage: dotnet run --file tests/native-baseline/corpus/LegacyCorpus.cs -- write|check <corpus.json>
//
// Every case is encoded with AMQPNetLite 2.5.5 (the package referenced by src/ServiceBusLite at fee79f6)
// and decoded twice: once by AMQPNetLite and once by SpecReader, a hand-written AMQP 1.0 reader that
// shares no code with AMQPNetLite. Both decodes must match the expected canonical JSON before any file
// is written or compared.

using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using Amqp;
using Amqp.Framing;
using Amqp.Types;




if (args.Length != 2 || args[0] is not ("write" or "check"))
{
    Console.Error.WriteLine("usage: LegacyCorpus.cs write|check <corpus.json>");
    return 2;
}

var cases = Corpus.Build();
var root = new JsonObject
{
    ["schema"] = "servicebus-lite/native-legacy-corpus/v1",
    ["encoder"] = "AMQPNetLite 2.5.5 (NuGet; the package src/ServiceBusLite references at fee79f6)",
    ["caseCount"] = cases.Count,
    ["cases"] = new JsonArray(cases.Select(c => (JsonNode)c.ToJson()).ToArray()),
};
var text = root.ToJsonString(new JsonSerializerOptions
{
    WriteIndented = true,
    Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
}) + "\n";

var path = args[1];
if (args[0] == "write")
{
    File.WriteAllText(path, text, new UTF8Encoding(false));
    Console.WriteLine($"wrote {cases.Count} cases to {path}");
    return 0;
}

var committed = File.Exists(path) ? File.ReadAllText(path) : null;
if (committed != text)
{
    Console.Error.WriteLine($"{path} is out of date; run tests/native-baseline/corpus/run.sh write");
    return 1;
}
Console.WriteLine($"checked {cases.Count} cases; {path} is up to date");
return 0;

internal static class Hex
{
    public static string Of(ReadOnlySpan<byte> bytes) => Convert.ToHexString(bytes).ToLowerInvariant();
}

// Canonical JSON for values. Integers are decimal strings, floats are IEEE bit patterns, binary is hex,
// timestamps are epoch milliseconds, and uuids are lowercase RFC 4122 text.
internal static class Canon
{
    private static string I(object v) => Convert.ToString(v, CultureInfo.InvariantCulture)!;

    public static JsonObject Typed(string type, string field, string value) => new() { ["type"] = type, [field] = value };

    public static JsonObject Bool(bool b) => new() { ["type"] = "boolean", ["value"] = b };

    public static JsonObject Value(object? o)
    {
        switch (o)
        {
            case null: return new() { ["type"] = "null" };
            case bool b: return Bool(b);
            case byte u8: return Typed("ubyte", "value", I(u8));
            case sbyte i8: return Typed("byte", "value", I(i8));
            case ushort u16: return Typed("ushort", "value", I(u16));
            case short i16: return Typed("short", "value", I(i16));
            case uint u32: return Typed("uint", "value", I(u32));
            case int i32: return Typed("int", "value", I(i32));
            case ulong u64: return Typed("ulong", "value", I(u64));
            case long i64: return Typed("long", "value", I(i64));
            case float f: return new() { ["type"] = "float", ["bits"] = "0x" + BitConverter.SingleToUInt32Bits(f).ToString("x8", CultureInfo.InvariantCulture) };
            case double d: return new() { ["type"] = "double", ["bits"] = "0x" + BitConverter.DoubleToUInt64Bits(d).ToString("x16", CultureInfo.InvariantCulture) };
            case char c: return Typed("char", "value", I((int)c));
            case DateTime dt: return Typed("timestamp", "value", I(EpochMs(dt)));
            case Guid g: return Typed("uuid", "value", g.ToString("D"));
            case byte[] bytes: return new() { ["type"] = "binary", ["hex"] = Hex.Of(bytes) };
            case string s: return Typed("string", "value", s);
            case Symbol sym: return Typed("symbol", "value", sym.ToString());
            case Amqp.Types.Decimal dec:
                var type = dec.Bytes.Length switch { 4 => "decimal32", 8 => "decimal64", 16 => "decimal128", _ => throw new InvalidDataException("decimal width") };
                return new() { ["type"] = type, ["hex"] = Hex.Of(dec.Bytes) };
            case Map map: return MapValue(map);
            case System.Collections.IList list:
                var items = new JsonArray();
                foreach (var item in list)
                {
                    items.Push(Value(item));
                }
                return new() { ["type"] = "list", ["items"] = items };
            case DescribedValue described:
                return new()
                {
                    ["type"] = "described",
                    ["descriptor"] = Value(described.Descriptor),
                    ["value"] = Value(described.Value),
                };
            default:
                throw new NotSupportedException("no canonical form for " + o.GetType().FullName);
        }
    }

    public static JsonObject MapValue(System.Collections.IDictionary map)
    {
        var entries = new JsonArray();
        foreach (System.Collections.DictionaryEntry kv in map)
        {
            entries.Push(new JsonArray(Value(kv.Key), Value(kv.Value)));
        }
        return new() { ["type"] = "map", ["entries"] = entries };
    }

    private static long EpochMs(DateTime dt)
    {
        var utc = dt.Kind == DateTimeKind.Local ? dt.ToUniversalTime() : DateTime.SpecifyKind(dt, DateTimeKind.Utc);
        return (utc.Ticks - DateTime.UnixEpoch.Ticks) / TimeSpan.TicksPerMillisecond;
    }
}

// Canonical message with spec defaults for absent header fields. The message-format is a transfer
// property, not part of the message bytes, so it is not part of the canonical form.
internal static class MessageCanon
{
    private static readonly string[] PropertyNames =
    [
        "message-id", "user-id", "to", "subject", "reply-to", "correlation-id", "content-type",
        "content-encoding", "absolute-expiry-time", "creation-time", "group-id", "group-sequence", "reply-to-group-id",
    ];

    public static JsonObject FromLegacy(Amqp.Message m)
    {
        var o = new JsonObject();
        var h = m.Header;
        var present = h is not null;
        o["header"] = new JsonObject
        {
            ["durable"] = Canon.Bool(present && h!.HasField(0) && h.Durable),
            ["priority"] = Canon.Typed("ubyte", "value", (present && h!.HasField(1) ? h.Priority : (byte)4).ToString(CultureInfo.InvariantCulture)),
            ["ttl"] = present && h!.HasField(2) ? Canon.Typed("uint", "value", h.Ttl.ToString(CultureInfo.InvariantCulture)) : null,
            ["firstAcquirer"] = Canon.Bool(present && h!.HasField(3) && h.FirstAcquirer),
            ["deliveryCount"] = Canon.Typed("uint", "value", (present && h!.HasField(4) ? h.DeliveryCount : 0u).ToString(CultureInfo.InvariantCulture)),
        };
        o["deliveryAnnotations"] = m.DeliveryAnnotations is { } da ? Canon.MapValue(da.Map) : null;
        o["messageAnnotations"] = m.MessageAnnotations is { } ma ? Canon.MapValue(ma.Map) : null;

        var p = m.Properties;
        object?[] values =
        [
            p?.GetMessageId(), p?.UserId, p?.To, p?.Subject, p?.ReplyTo, p?.GetCorrelationId(),
            p?.ContentType, p?.ContentEncoding, p?.AbsoluteExpiryTime, p?.CreationTime, p?.GroupId,
            p?.GroupSequence, p?.ReplyToGroupId,
        ];
        var props = new JsonObject();
        for (var i = 0; i < PropertyNames.Length; i++)
        {
            var set = p is not null && p.HasField(i) && values[i] is not null;
            props[PropertyNames[i]] = set ? Canon.Value(values[i]) : null;
        }
        o["properties"] = props;
        o["applicationProperties"] = m.ApplicationProperties is { } ap ? Canon.MapValue(ap.Map) : null;
        o["body"] = Body(m.BodySection);
        o["footer"] = m.Footer is { } f ? Canon.MapValue(f.Map) : null;
        return o;
    }

    private static JsonObject Body(object? section) => section switch
    {
        null => new() { ["kind"] = "none" },
        Data d => DataSections([d.Binary]),
        DataList dl => DataSections(Lists.All(dl).Select(d => d.Binary)),
        AmqpValue v => new() { ["kind"] = "amqp-value", ["value"] = Canon.Value(v.Value) },
        AmqpSequence s => Sequence(s.List),
        _ => throw new NotSupportedException("body section " + section.GetType().Name),
    };

    private static JsonObject DataSections(IEnumerable<byte[]> sections)
    {
        var array = new JsonArray();
        foreach (var bytes in sections)
        {
            array.Push(Hex.Of(bytes));
        }
        return new() { ["kind"] = "data", ["sections"] = array };
    }

    private static JsonObject Sequence(System.Collections.IList items)
    {
        var array = new JsonArray();
        foreach (var item in items)
        {
            array.Push(Canon.Value(item));
        }
        return new() { ["kind"] = "amqp-sequence", ["items"] = array };
    }
}

// Canonical disposition outcome.
internal static class StateCanon
{
    public static JsonObject FromLegacy(object state) => state switch
    {
        Accepted => new() { ["outcome"] = "accepted" },
        Released => new() { ["outcome"] = "released" },
        Rejected r => new() { ["outcome"] = "rejected", ["error"] = r.Error is { } e ? ErrorCanon(e) : null },
        Modified m => new()
        {
            ["outcome"] = "modified",
            ["deliveryFailed"] = Canon.Bool(m.DeliveryFailed),
            ["undeliverableHere"] = Canon.Bool(m.UndeliverableHere),
            ["messageAnnotations"] = m.MessageAnnotations is { } f ? Canon.MapValue(f) : null,
        },
        _ => throw new NotSupportedException(state.GetType().Name),
    };

    private static JsonObject ErrorCanon(Error e) => new()
    {
        ["condition"] = e.Condition is { } c ? Canon.Value(c) : null,
        ["description"] = e.Description is { } d ? Canon.Value(d) : null,
        ["info"] = e.Info is { } i ? Canon.MapValue(i) : null,
    };
}

// Hand-written AMQP 1.0 reader. Type constructors and section descriptors follow the AMQP 1.0 type
// system; the code shares nothing with AMQPNetLite and produces the same canonical JSON.
internal sealed class SpecReader(byte[] data)
{
    private int pos;

    public bool AtEnd => pos == data.Length;

    private byte Take()
    {
        if (pos >= data.Length)
        {
            throw new InvalidDataException("truncated");
        }
        return data[pos++];
    }

    private byte[] Bytes(int n)
    {
        if (n < 0 || data.Length - pos < n)
        {
            throw new InvalidDataException("truncated");
        }
        var r = data[pos..(pos + n)];
        pos += n;
        return r;
    }

    private ulong BigEndian(int n)
    {
        ulong v = 0;
        foreach (var b in Bytes(n))
        {
            v = (v << 8) | b;
        }
        return v;
    }

    private int Size(int width) => width == 1 ? Take() : checked((int)BigEndian(4));

    private static string I(object v) => Convert.ToString(v, CultureInfo.InvariantCulture)!;

    public JsonObject Value()
    {
        var code = Take();
        switch (code)
        {
            case 0x00:
                var descriptor = Value();
                var value = Value();
                return new() { ["type"] = "described", ["descriptor"] = descriptor, ["value"] = value };
            case 0x40: return new() { ["type"] = "null" };
            case 0x41: return Canon.Bool(true);
            case 0x42: return Canon.Bool(false);
            case 0x56:
                var flag = Take();
                if (flag > 1)
                {
                    throw new InvalidDataException("boolean");
                }
                return Canon.Bool(flag == 1);
            case 0x43: return Canon.Typed("uint", "value", "0");
            case 0x44: return Canon.Typed("ulong", "value", "0");
            case 0x45: return Compound(0, 0, 0);
            case 0x50: return Canon.Typed("ubyte", "value", I(Take()));
            case 0x51: return Canon.Typed("byte", "value", I((sbyte)Take()));
            case 0x52: return Canon.Typed("uint", "value", I(Take()));
            case 0x53: return Canon.Typed("ulong", "value", I(Take()));
            case 0x54: return Canon.Typed("int", "value", I((sbyte)Take()));
            case 0x55: return Canon.Typed("long", "value", I((sbyte)Take()));
            case 0x60: return Canon.Typed("ushort", "value", I(BigEndian(2)));
            case 0x61: return Canon.Typed("short", "value", I((short)BigEndian(2)));
            case 0x70: return Canon.Typed("uint", "value", I(BigEndian(4)));
            case 0x71: return Canon.Typed("int", "value", I((int)BigEndian(4)));
            case 0x80: return Canon.Typed("ulong", "value", I(BigEndian(8)));
            case 0x81: return Canon.Typed("long", "value", I((long)BigEndian(8)));
            case 0x72: return new() { ["type"] = "float", ["bits"] = "0x" + BigEndian(4).ToString("x8", CultureInfo.InvariantCulture) };
            case 0x82: return new() { ["type"] = "double", ["bits"] = "0x" + BigEndian(8).ToString("x16", CultureInfo.InvariantCulture) };
            case 0x73: return Canon.Typed("char", "value", I(BigEndian(4)));
            case 0x83: return Canon.Typed("timestamp", "value", I((long)BigEndian(8)));
            case 0x74: return new() { ["type"] = "decimal32", ["hex"] = Hex.Of(Bytes(4)) };
            case 0x84: return new() { ["type"] = "decimal64", ["hex"] = Hex.Of(Bytes(8)) };
            case 0x94: return new() { ["type"] = "decimal128", ["hex"] = Hex.Of(Bytes(16)) };
            case 0x98:
                var u = Hex.Of(Bytes(16));
                return Canon.Typed("uuid", "value", $"{u[..8]}-{u[8..12]}-{u[12..16]}-{u[16..20]}-{u[20..]}");
            case 0xA0: return new() { ["type"] = "binary", ["hex"] = Hex.Of(Bytes(Size(1))) };
            case 0xB0: return new() { ["type"] = "binary", ["hex"] = Hex.Of(Bytes(Size(4))) };
            case 0xA1: return Canon.Typed("string", "value", Encoding.UTF8.GetString(Bytes(Size(1))));
            case 0xB1: return Canon.Typed("string", "value", Encoding.UTF8.GetString(Bytes(Size(4))));
            case 0xA3: return Canon.Typed("symbol", "value", Encoding.ASCII.GetString(Bytes(Size(1))));
            case 0xB3: return Canon.Typed("symbol", "value", Encoding.ASCII.GetString(Bytes(Size(4))));
            case 0xC0: return CompoundWithSize(1);
            case 0xD0: return CompoundWithSize(4);
            case 0xC1: return MapWithSize(1);
            case 0xD1: return MapWithSize(4);
            default: throw new InvalidDataException($"unsupported constructor 0x{code:x2}");
        }
    }

    private JsonObject CompoundWithSize(int width)
    {
        var size = Size(width);
        var start = pos;
        var count = Size(width);
        var result = Compound(count, start, size);
        return result;
    }

    private JsonObject Compound(int count, int start, int size)
    {
        var array = new JsonArray();
        for (var i = 0; i < count; i++)
        {
            array.Push(Value());
        }
        if (size != 0 && pos - start != size)
        {
            throw new InvalidDataException("list size");
        }
        return new() { ["type"] = "list", ["items"] = array };
    }

    private JsonObject MapWithSize(int width)
    {
        var size = Size(width);
        var start = pos;
        var count = Size(width);
        if (count % 2 != 0)
        {
            throw new InvalidDataException("map count");
        }
        var entries = new JsonArray();
        for (var i = 0; i < count; i += 2)
        {
            entries.Push(new JsonArray(Value(), Value()));
        }
        if (pos - start != size)
        {
            throw new InvalidDataException("map size");
        }
        return new() { ["type"] = "map", ["entries"] = entries };
    }

    // Reads one top-level section and returns its name, raw bytes and described value.
    public (string Name, byte[] Bytes, JsonObject Value) Section()
    {
        var start = pos;
        var described = Value();
        if (described["type"]?.GetValue<string>() != "described")
        {
            throw new InvalidDataException("section not described");
        }
        var code = described["descriptor"]!["value"]!.GetValue<string>();
        var name = code switch
        {
            "112" => "header",
            "113" => "delivery-annotations",
            "114" => "message-annotations",
            "115" => "properties",
            "116" => "application-properties",
            "117" => "data",
            "118" => "amqp-sequence",
            "119" => "amqp-value",
            "120" => "footer",
            _ => throw new InvalidDataException("unknown section " + code),
        };
        return (name, data[start..pos], (JsonObject)described["value"]!.DeepClone());
    }
}

internal static class SpecMessage
{
    private static readonly string[] Order = ["header", "delivery-annotations", "message-annotations", "properties", "application-properties", "body", "footer"];

    public static (JsonObject Message, List<(string Name, byte[] Bytes)> Sections) Decode(byte[] data)
    {
        var reader = new SpecReader(data);
        var sections = new List<(string Name, byte[] Bytes)>();
        var values = new Dictionary<string, JsonObject>();
        var body = new List<(string Name, JsonObject Value)>();
        var lastRank = -1;
        while (!reader.AtEnd)
        {
            var (name, bytes, value) = reader.Section();
            sections.Add((name, bytes));
            var group = name is "data" or "amqp-sequence" or "amqp-value" ? "body" : name;
            var rank = Array.IndexOf(Order, group);
            if (rank < lastRank)
            {
                throw new InvalidDataException("section order");
            }
            if (rank != 5 && values.ContainsKey(name))
            {
                throw new InvalidDataException("duplicate section");
            }
            lastRank = rank;
            if (rank == 5)
            {
                body.Add((name, value));
            }
            else
            {
                values[name] = value;
            }
        }

        var h = values.GetValueOrDefault("header")?["items"] as JsonArray;
        var p = values.GetValueOrDefault("properties")?["items"] as JsonArray;
        var message = new JsonObject
        {
            ["header"] = new JsonObject
            {
                ["durable"] = Field(h, 0) ?? Canon.Bool(false),
                ["priority"] = Field(h, 1) ?? Canon.Typed("ubyte", "value", "4"),
                ["ttl"] = Field(h, 2),
                ["firstAcquirer"] = Field(h, 3) ?? Canon.Bool(false),
                ["deliveryCount"] = Field(h, 4) ?? Canon.Typed("uint", "value", "0"),
            },
            ["deliveryAnnotations"] = values.GetValueOrDefault("delivery-annotations"),
            ["messageAnnotations"] = values.GetValueOrDefault("message-annotations"),
        };
        var props = new JsonObject();
        string[] names =
        [
            "message-id", "user-id", "to", "subject", "reply-to", "correlation-id", "content-type",
            "content-encoding", "absolute-expiry-time", "creation-time", "group-id", "group-sequence", "reply-to-group-id",
        ];
        for (var i = 0; i < names.Length; i++)
        {
            props[names[i]] = Field(p, i);
        }
        message["properties"] = props;
        message["applicationProperties"] = values.GetValueOrDefault("application-properties");
        message["body"] = Body(body);
        message["footer"] = values.GetValueOrDefault("footer");
        return (message, sections);
    }

    private static JsonNode? Field(JsonArray? items, int index)
    {
        if (items is null || index >= items.Count)
        {
            return null;
        }
        var node = items[index];
        return node is not null && node["type"]?.GetValue<string>() == "null" ? null : node?.DeepClone();
    }

    private static JsonObject Body(List<(string Name, JsonObject Value)> body)
    {
        if (body.Count == 0)
        {
            return new() { ["kind"] = "none" };
        }
        if (body.All(b => b.Name == "data"))
        {
            var array = new JsonArray();
            foreach (var b in body)
            {
                array.Push(b.Value["hex"]!.GetValue<string>());
            }
            return new() { ["kind"] = "data", ["sections"] = array };
        }
        if (body.Count != 1)
        {
            throw new InvalidDataException("mixed body sections");
        }
        return body[0].Name switch
        {
            "amqp-value" => new() { ["kind"] = "amqp-value", ["value"] = body[0].Value.DeepClone() },
            "amqp-sequence" => new() { ["kind"] = "amqp-sequence", ["items"] = body[0].Value["items"]!.DeepClone() },
            _ => throw new InvalidDataException("body"),
        };
    }
}

internal static class SpecState
{
    public static JsonObject Decode(byte[] data)
    {
        var reader = new SpecReader(data);
        var described = reader.Value();
        if (!reader.AtEnd)
        {
            throw new InvalidDataException("trailing bytes");
        }
        var code = described["descriptor"]!["value"]!.GetValue<string>();
        var items = described["value"]!["items"]!.AsArray();
        JsonNode? At(int i) => i < items.Count ? items[i]?.DeepClone() : null;
        return code switch
        {
            "36" => new() { ["outcome"] = "accepted" },
            "38" => new() { ["outcome"] = "released" },
            "37" => new() { ["outcome"] = "rejected", ["error"] = At(0) is { } e ? Error(e) : null },
            "39" => new()
            {
                ["outcome"] = "modified",
                ["deliveryFailed"] = At(0) ?? Canon.Bool(false),
                ["undeliverableHere"] = At(1) ?? Canon.Bool(false),
                ["messageAnnotations"] = At(2),
            },
            _ => throw new InvalidDataException("unknown state " + code),
        };
    }

    private static JsonObject Error(JsonNode node)
    {
        var items = node["value"]!["items"]!.AsArray();
        JsonNode? At(int i) => i < items.Count ? items[i]?.DeepClone() : null;
        return new() { ["condition"] = At(0), ["description"] = At(1), ["info"] = At(2) };
    }
}

internal sealed class Case
{
    public required string Id { get; init; }
    public required string Category { get; init; }
    public required string Description { get; init; }
    public required string Kind { get; init; }
    public required byte[] Bytes { get; init; }
    public required JsonNode Expected { get; init; }
    public JsonArray? Sections { get; init; }
    public string? RewriteOf { get; init; }
    public string[]? UnchangedSections { get; init; }
    public string? Legacy { get; init; }
    public bool? ReencodeIdentical { get; init; }
    public string? Note { get; init; }

    public JsonObject ToJson()
    {
        var o = new JsonObject
        {
            ["id"] = Id,
            ["category"] = Category,
            ["description"] = Description,
            ["kind"] = Kind,
            ["length"] = Bytes.Length,
            ["sha256"] = Convert.ToHexString(SHA256.HashData(Bytes)).ToLowerInvariant(),
        };
        if (Kind != "size-boundary")
        {
            o["hex"] = Hex.Of(Bytes);
        }
        if (Note is not null)
        {
            o["encoderNote"] = Note;
        }
        if (Sections is not null)
        {
            o["sections"] = Sections.DeepClone();
        }
        o["expected"] = Expected.DeepClone();
        if (RewriteOf is not null)
        {
            o["rewriteOf"] = RewriteOf;
        }
        if (UnchangedSections is not null)
        {
            o["unchangedSections"] = new JsonArray(UnchangedSections.Select(s => (JsonNode)JsonValue.Create(s)!).ToArray());
        }
        if (Legacy is not null)
        {
            o["legacy"] = new JsonObject
            {
                ["decode"] = Legacy,
                ["reencodeIdentical"] = ReencodeIdentical is { } same ? JsonValue.Create(same) : null,
            };
        }
        return o;
    }
}

internal static class Corpus
{
    private const int MaxMessageSize = 256 * 1024;
    private const uint BatchedMessageFormat = 0x80013700;
    private static readonly Symbol LockLost = new("com.microsoft:message-lock-lost");
    private static readonly List<Case> Registry = [];

    public static List<Case> Build()
    {
        Registry.Clear();
        MessageIdCases();
        ManagementCases();
        DeadLetterCases();
        ActionCases();
        WidthCases();
        BodyCases();
        AnnotationCases();
        DescribedCases();
        BatchCases();
        MalformedCases();
        SizeCases();
        return [.. Registry];
    }

    private static void Add(Case c) => Registry.Add(c);

    private static Data Payload(string text) => new() { Binary = Encoding.UTF8.GetBytes(text) };

    private static Properties Props(object? messageId, object? correlationId, string? subject)
    {
        var p = new Properties { Subject = subject };
        if (messageId is not null)
        {
            p.SetMessageId(messageId);
        }
        if (correlationId is not null)
        {
            p.SetCorrelationId(correlationId);
        }
        return p;
    }

    private static Message Simple(object? messageId, object? correlationId = null) => new()
    {
        Properties = Props(messageId, correlationId, "s"),
        BodySection = Payload("payload"),
    };

    private static Message WithProps(ApplicationProperties ap) => new()
    {
        Properties = Props("widths", null, null),
        ApplicationProperties = ap,
        BodySection = Payload("widths"),
    };

    private static byte[] Encode(Amqp.Message m)
    {
        var buffer = m.Encode();
        return buffer.Buffer.AsSpan(buffer.Offset, buffer.Length).ToArray();
    }

    private static byte[] EncodeDescribed(Described d)
    {
        var buffer = new ByteBuffer(256, true);
        d.Encode(buffer);
        return buffer.Buffer.AsSpan(buffer.Offset, buffer.Length).ToArray();
    }

    private static JsonArray SectionArray(List<(string Name, byte[] Bytes)> sections)
    {
        var array = new JsonArray();
        foreach (var s in sections)
        {
            array.Push(new JsonObject { ["name"] = s.Name, ["hex"] = Hex.Of(s.Bytes) });
        }
        return array;
    }

    // The expected form is the spec-level decode of the bytes. The input object must match it unless
    // the case documents an encoder normalization (AMQPNetLite writes some input shapes differently).
    private static void Emit(string id, string category, string description, Amqp.Message message,
        string? rewriteOf = null, string[]? unchanged = null, string? normalization = null)
    {
        var bytes = Encode(message);
        var legacy = Amqp.Message.Decode(new ByteBuffer(bytes, 0, bytes.Length, bytes.Length));
        var (expected, sections) = SpecMessage.Decode(bytes);
        var inputCanon = MessageCanon.FromLegacy(message);
        if (inputCanon.ToJsonString() != expected.ToJsonString())
        {
            var adjusted = (JsonObject)inputCanon.DeepClone();
            if (message.BodySection is null && expected["body"]!["value"]?["type"]?.GetValue<string>() == "null")
            {
                adjusted["body"] = expected["body"]!.DeepClone();
                normalization ??= "AMQPNetLite writes an absent body as an empty amqp-value null section";
            }
            if (adjusted.ToJsonString() != expected.ToJsonString())
            {
                throw new InvalidOperationException(id + ": input object differs from its wire form\n" + inputCanon.ToJsonString() + "\n" + expected.ToJsonString());
            }
        }
        if (MessageCanon.FromLegacy(legacy).ToJsonString() != expected.ToJsonString())
        {
            throw new InvalidOperationException(id + ": AMQPNetLite decode differs from spec decode\n" + MessageCanon.FromLegacy(legacy).ToJsonString() + "\n" + expected.ToJsonString());
        }
        var reencode = Encode(legacy);
        if (sections.SelectMany(s => s.Bytes).ToArray().AsSpan().SequenceEqual(bytes) is false)
        {
            throw new InvalidOperationException(id + ": spec sections do not cover the message");
        }
        if (unchanged is not null)
        {
            CheckUnchanged(id, rewriteOf, unchanged, sections);
        }
        Add(new Case
        {
            Id = id,
            Category = category,
            Description = description,
            Kind = "message",
            Bytes = bytes,
            Expected = expected,
            Sections = SectionArray(sections),
            RewriteOf = rewriteOf,
            UnchangedSections = unchanged,
            Legacy = "matches-expected",
            ReencodeIdentical = reencode.AsSpan().SequenceEqual(bytes),
            Note = normalization,
        });
    }

    private static void CheckUnchanged(string id, string? rewriteOf, string[] names, List<(string Name, byte[] Bytes)> sections)
    {
        if (rewriteOf is null)
        {
            throw new InvalidOperationException(id + ": unchanged sections need rewriteOf");
        }
        var original = Registry.Single(c => c.Id == rewriteOf).Sections!
            .Select(s => (Name: s!["name"]!.GetValue<string>(), Bytes: Convert.FromHexString(s["hex"]!.GetValue<string>())))
            .ToList();
        foreach (var name in names)
        {
            var before = GroupBytes(original, name);
            if (before.Length == 0)
            {
                throw new InvalidOperationException($"{id}: rewrite source has no {name} section");
            }
            if (!before.AsSpan().SequenceEqual(GroupBytes(sections, name)))
            {
                throw new InvalidOperationException($"{id}: section {name} changed");
            }
        }
    }

    private static byte[] GroupBytes(IEnumerable<(string Name, byte[] Bytes)> sections, string name) =>
        [.. sections.Where(s => name == "body" ? s.Name is "data" or "amqp-sequence" or "amqp-value" : s.Name == name)
            .SelectMany(s => s.Bytes)];


    private static void Dispose(string id, string description, Described state)
    {
        var bytes = EncodeDescribed(state);
        var expected = StateCanon.FromLegacy(state);
        var decoded = Amqp.Types.Encoder.ReadObject(new ByteBuffer(bytes, 0, bytes.Length, bytes.Length));
        if (StateCanon.FromLegacy(decoded).ToJsonString() != expected.ToJsonString())
        {
            throw new InvalidOperationException(id + ": AMQPNetLite state decode differs");
        }
        var spec = SpecState.Decode(bytes);
        if (spec.ToJsonString() != expected.ToJsonString())
        {
            throw new InvalidOperationException(id + ": spec state differs");
        }
        Add(new Case
        {
            Id = id,
            Category = "action",
            Description = description,
            Kind = "delivery-state",
            Bytes = bytes,
            Expected = expected,
            Legacy = "matches-expected",
        });
    }

    private static void MessageIdCases()
    {
        Emit("mid-string", "message-id", "string message-id and correlation-id", Simple("order-0001", "corr-0001"));
        Emit("mid-numeric-string", "message-id", "numeric-looking string IDs are not coerced", Simple("00042", "42"));
        Emit("mid-ulong", "message-id", "ulong message-id 42 and ulong correlation-id 0", Simple(42UL, 0UL));
        Emit("mid-ulong-max", "message-id", "ulong maximum and 2^53+1 keep full width", Simple(18446744073709551615UL, 9007199254740993UL));
        Emit("mid-uuid", "message-id", "uuid message-id (RFC 4122 example) and uuid correlation-id",
            Simple(Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"), Guid.Parse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")));
        Emit("mid-binary", "message-id", "binary message-id and empty binary correlation-id", Simple(new byte[] { 0x00, 0x01, 0xff }, Array.Empty<byte>()));
        Emit("mid-absent", "message-id", "properties section without message-id or correlation-id",
            new Message { Properties = new Properties { Subject = "no-id" }, BodySection = Payload("payload") });
        Emit("mid-explicit-null", "message-id", "message-id written as explicit null ahead of subject",
            new Message { Properties = new Properties { Subject = "null-id", MessageId = null }, BodySection = Payload("payload") });
    }

    private static void ManagementCases()
    {
        var innerBytes = Encode(new Message { Properties = Props("peek-1", null, null), BodySection = Payload("peeked") });
        var request = Props(42UL, null, null);
        request.ReplyTo = "$management";
        var correlatedUlong = new Properties();
        correlatedUlong.SetCorrelationId(7UL);
        var correlatedGuid = new Properties();
        correlatedGuid.SetCorrelationId(Guid.Parse("0f0e0d0c-0b0a-0908-0706-050403020100"));

        Emit("mgmt-request-peek", "management", "peek request with operation, body map and ulong message-id",
            new Message
            {
                Properties = request,
                ApplicationProperties = new ApplicationProperties { ["operation"] = "com.microsoft:peek-message", ["associated-link-name"] = "peek-link" },
                BodySection = new AmqpValue { Value = new Map { ["from-sequence-number"] = 1L, ["message-count"] = 10 } },
            });
        Emit("mgmt-response-peek-ok", "management", "peek response with nested message bytes and int status",
            new Message
            {
                Properties = correlatedUlong,
                ApplicationProperties = new ApplicationProperties { ["statusCode"] = 200, ["statusDescription"] = "OK" },
                BodySection = new AmqpValue { Value = new Map { ["messages"] = new List<Map> { new() { ["message"] = innerBytes } } } },
            });
        Emit("mgmt-response-no-content", "management", "empty peek response with status 204",
            new Message
            {
                Properties = new Properties(),
                ApplicationProperties = new ApplicationProperties { ["statusCode"] = 204, ["statusDescription"] = "No content" },
                BodySection = new AmqpValue { Value = new Map { ["messages"] = new List<Map>() } },
            });
        Emit("mgmt-response-not-found", "management", "not-found reply with errorCondition symbol",
            new Message
            {
                Properties = new Properties { CorrelationId = "req-7" },
                ApplicationProperties = new ApplicationProperties
                {
                    ["statusCode"] = 404,
                    ["statusDescription"] = "The deferred message was not found.",
                    ["errorCondition"] = new Symbol("com.microsoft:message-not-found"),
                },
                BodySection = new AmqpValue { Value = new Map { ["messages"] = new List<Map>() } },
            });
        Emit("mgmt-response-lock-lost", "management", "update-disposition lock-lost reply with uuid correlation-id and status 410",
            new Message
            {
                Properties = correlatedGuid,
                ApplicationProperties = new ApplicationProperties { ["statusCode"] = 410, ["statusDescription"] = "Message lock was lost." },
                BodySection = new AmqpValue { Value = new Map() },
            });
        Emit("mgmt-response-receive-by-sequence", "management", "receive-by-sequence reply with message bytes and uuid lock-token",
            new Message
            {
                Properties = correlatedUlong,
                ApplicationProperties = new ApplicationProperties { ["statusCode"] = 200 },
                BodySection = new AmqpValue
                {
                    Value = new Map
                    {
                        ["messages"] = new List<Map>
                        {
                            new() { ["message"] = innerBytes, ["lock-token"] = Guid.Parse("11111111-2222-3333-4444-555555555555") },
                        },
                    },
                },
            });
        Emit("mgmt-response-schedule", "management", "schedule reply with ulong sequence-number list",
            new Message
            {
                Properties = new Properties(),
                ApplicationProperties = new ApplicationProperties { ["statusCode"] = 200 },
                BodySection = new AmqpValue { Value = new Map { ["sequence-numbers"] = new List<object> { 101UL, 102UL } } },
            });
        Emit("mgmt-response-renew-expiration", "management", "renew-lock reply with timestamp expiration",
            new Message
            {
                Properties = new Properties(),
                ApplicationProperties = new ApplicationProperties { ["statusCode"] = 200 },
                BodySection = new AmqpValue { Value = new Map { ["expiration"] = DateTime.UnixEpoch.AddMilliseconds(1704164645678) } },
            });
        Emit("mgmt-response-disabled", "management", "entity-disabled reply with status 400",
            new Message
            {
                Properties = new Properties(),
                ApplicationProperties = new ApplicationProperties
                {
                    ["statusCode"] = 400,
                    ["errorCondition"] = new Symbol("com.microsoft:entity-disabled"),
                    ["statusDescription"] = "The messaging entity is disabled for this operation.",
                },
                BodySection = new AmqpValue { Value = new Map() },
            });
        Emit("mgmt-cbs-response-no-body", "management", "CBS put-token style response with int status and no body section",
            new Message
            {
                Properties = new Properties(),
                ApplicationProperties = new ApplicationProperties { ["status-code"] = 202, ["status-description"] = "Accepted" },
            });
    }

    private static void DeadLetterCases()
    {
        Emit("dlq-message-full", "dead-letter", "dead-lettered message with reason, description and sequence/enqueue annotations",
            new Message
            {
                Header = new Header { Durable = true, Priority = 4, Ttl = 60000, FirstAcquirer = false, DeliveryCount = 10 },
                MessageAnnotations = new MessageAnnotations
                {
                    [new Symbol("x-opt-sequence-number")] = 17UL,
                    [new Symbol("x-opt-enqueued-time")] = DateTime.UnixEpoch.AddMilliseconds(1704164645000),
                },
                Properties = Props("dlq-1", null, "orders"),
                ApplicationProperties = new ApplicationProperties
                {
                    ["DeadLetterReason"] = "MaxDeliveryCountExceeded",
                    ["DeadLetterErrorDescription"] = "Message could not be consumed after 10 attempts.",
                },
                BodySection = Payload("dead"),
            });
        Emit("dlq-reason-only", "dead-letter", "dead-letter metadata with reason but no description",
            new Message
            {
                Properties = Props(3UL, null, null),
                ApplicationProperties = new ApplicationProperties { ["DeadLetterReason"] = "TTLExpiredException" },
                BodySection = Payload("expired"),
            });
    }

    private static void ActionCases()
    {
        Dispose("action-accepted", "accepted outcome", new Accepted());
        Dispose("action-released", "released outcome", new Released());
        Dispose("action-rejected-empty", "rejected outcome without error", new Rejected());
        Dispose("action-rejected-dead-letter", "rejected with error info carrying DeadLetterReason and DeadLetterErrorDescription",
            new Rejected
            {
                Error = new Error(new Symbol("com.example:synthetic-dead-letter"))
                {
                    Description = "synthetic",
                    Info = new Fields
                    {
                        [new Symbol("DeadLetterReason")] = "Synthetic",
                        [new Symbol("DeadLetterErrorDescription")] = "synthetic description",
                    },
                },
            });
        Dispose("action-rejected-lock-lost", "rejected with message-lock-lost condition", new Rejected { Error = new Error(LockLost) });
        Dispose("action-modified", "modified outcome with delivery-failed and annotations",
            new Modified
            {
                DeliveryFailed = true,
                UndeliverableHere = false,
                MessageAnnotations = new Fields { [new Symbol("x-opt-attempt")] = 2U },
            });
        Dispose("action-modified-undeliverable", "modified outcome with undeliverable-here", new Modified { DeliveryFailed = false, UndeliverableHere = true });

        Emit("action-rewrite-dead-letter-original", "action-rewrite", "message before a dead-letter rewrite",
            new Message
            {
                Header = new Header { Durable = true, Priority = 4, Ttl = 300000, DeliveryCount = 1 },
                MessageAnnotations = new MessageAnnotations { [new Symbol("x-opt-partition-key")] = "tenant-1" },
                Properties = Props("rw-1", "corr-rw", "orders"),
                ApplicationProperties = new ApplicationProperties { ["order"] = 7 },
                BodySection = Payload("rewrite-payload"),
            });
        Emit("action-rewrite-dead-letter-added", "action-rewrite",
            "dead-letter rewrite adds reason and description; header, message-annotations, properties and body are unchanged",
            new Message
            {
                Header = new Header { Durable = true, Priority = 4, Ttl = 300000, DeliveryCount = 1 },
                MessageAnnotations = new MessageAnnotations { [new Symbol("x-opt-partition-key")] = "tenant-1" },
                Properties = Props("rw-1", "corr-rw", "orders"),
                ApplicationProperties = new ApplicationProperties
                {
                    ["order"] = 7,
                    ["DeadLetterReason"] = "rewrite",
                    ["DeadLetterErrorDescription"] = "added by action",
                },
                BodySection = Payload("rewrite-payload"),
            },
            "action-rewrite-dead-letter-original", ["header", "message-annotations", "properties", "body"]);

        Emit("action-rewrite-scheduled-original", "action-rewrite", "message with scheduled enqueue annotation before redrive",
            new Message
            {
                Header = new Header { Durable = true, Priority = 4, Ttl = 300000, DeliveryCount = 0 },
                MessageAnnotations = new MessageAnnotations
                {
                    [new Symbol("x-opt-scheduled-enqueue-time")] = DateTime.UnixEpoch.AddMilliseconds(1704164700000),
                },
                Properties = Props("sched-1", null, null),
                ApplicationProperties = new ApplicationProperties { ["order"] = 8 },
                BodySection = Payload("scheduled-payload"),
            });
        Emit("action-rewrite-scheduled-removed", "action-rewrite",
            "scheduled enqueue annotation removed by redrive; header, properties, application properties and body are unchanged",
            new Message
            {
                Header = new Header { Durable = true, Priority = 4, Ttl = 300000, DeliveryCount = 0 },
                Properties = Props("sched-1", null, null),
                ApplicationProperties = new ApplicationProperties { ["order"] = 8 },
                BodySection = Payload("scheduled-payload"),
            },
            "action-rewrite-scheduled-original", ["header", "properties", "application-properties", "body"]);
    }

    private static void WidthCases()
    {
        Emit("width-min", "property-width", "minimum values of every integer width in application properties",
            WithProps(new ApplicationProperties
            {
                ["sbyte-min"] = (sbyte)-128,
                ["ubyte-min"] = (byte)0,
                ["short-min"] = short.MinValue,
                ["ushort-min"] = (ushort)0,
                ["int-min"] = int.MinValue,
                ["uint-min"] = 0U,
                ["long-min"] = long.MinValue,
                ["ulong-min"] = 0UL,
                ["bool-false"] = false,
            }));
        Emit("width-max", "property-width", "maximum values of every integer width in application properties",
            WithProps(new ApplicationProperties
            {
                ["sbyte-max"] = (sbyte)127,
                ["ubyte-max"] = byte.MaxValue,
                ["short-max"] = short.MaxValue,
                ["ushort-max"] = ushort.MaxValue,
                ["int-max"] = int.MaxValue,
                ["uint-max"] = uint.MaxValue,
                ["long-max"] = long.MaxValue,
                ["ulong-max"] = ulong.MaxValue,
                ["bool-true"] = true,
            }));
        Emit("width-small", "property-width", "small values that use the compact encodings",
            WithProps(new ApplicationProperties
            {
                ["int-minus-one"] = -1,
                ["long-minus-one"] = -1L,
                ["uint-one"] = 1U,
                ["ulong-one"] = 1UL,
                ["int-zero"] = 0,
            }));
        Emit("width-misc", "property-width", "BMP char, finite float and double, strings, symbol, timestamps, binary and uuid",
            WithProps(new ApplicationProperties
            {
                ["char-e-acute"] = 'é',
                ["float-1.5"] = 1.5f,
                ["double-neg-zero"] = -0.0,
                ["string-utf8"] = "héllo 🙂",
                ["string-empty"] = "",
                ["symbol"] = new Symbol("com.microsoft:datetime-offset"),
                ["timestamp-positive"] = DateTime.UnixEpoch.AddMilliseconds(1704164645678),
                ["timestamp-negative"] = DateTime.UnixEpoch.AddMilliseconds(-1),
                ["timestamp-zero"] = DateTime.UnixEpoch,
                ["binary-empty"] = Array.Empty<byte>(),
                ["binary-three"] = new byte[] { 0x01, 0x02, 0xff },
                ["uuid"] = Guid.Parse("6ba7b810-9dad-11d1-80b4-00c04fd430c8"),
            }));
        Emit("width-nonfinite", "property-width", "NaN and infinity bit patterns for float and double",
            WithProps(new ApplicationProperties
            {
                ["float-nan"] = BitConverter.Int32BitsToSingle(0x7FC00001),
                ["float-inf"] = float.PositiveInfinity,
                ["double-nan"] = BitConverter.Int64BitsToDouble(0x7FF8000000000001),
                ["double-inf"] = double.NegativeInfinity,
            }));
        Emit("width-decimal", "property-width", "decimal32, decimal64 and decimal128 raw bytes",
            WithProps(new ApplicationProperties
            {
                ["decimal32"] = new Amqp.Types.Decimal([0x00, 0x00, 0x00, 0x7b]),
                ["decimal64"] = new Amqp.Types.Decimal([0, 0, 0, 0, 0, 0, 0x01, 0xc8]),
                ["decimal128"] = new Amqp.Types.Decimal([.. Enumerable.Range(1, 16).Select(i => (byte)i)]),
            }));
        Emit("width-null-and-nested", "property-width", "null value, list and map values inside application properties",
            WithProps(new ApplicationProperties
            {
                ["nullable"] = null,
                ["list"] = new List<object> { 1, "two", true },
                ["map"] = new Map { ["k"] = 3UL },
            }));
    }

    private static void BodyCases()
    {
        Emit("body-data-single", "body", "single data section", Simple("b1"));
        Emit("body-data-multiple", "body", "two data sections in one message",
            new Message { Properties = Props("b2", null, null), BodySection = Lists.Of(Payload("first"), Payload("second")) });
        Emit("body-data-empty", "body", "zero-length data section",
            new Message { Properties = Props("b3", null, null), BodySection = new Data { Binary = [] } });
        Emit("body-amqp-value-string", "body", "amqp-value holding a string",
            new Message { Properties = Props("b4", null, null), BodySection = new AmqpValue { Value = "text body" } });
        Emit("body-amqp-value-binary", "body", "amqp-value holding binary",
            new Message { Properties = Props("b5", null, null), BodySection = new AmqpValue { Value = new byte[] { 0x01, 0x02 } } });
        Emit("body-amqp-value-null", "body", "amqp-value holding null",
            new Message { Properties = Props("b6", null, null), BodySection = new AmqpValue { Value = null } });
        Emit("body-amqp-sequence", "body", "amqp-sequence of int, string and boolean",
            new Message { Properties = Props("b7", null, null), BodySection = new AmqpSequence { List = new List<object> { 1, "x", true } } });
        Emit("body-absent", "body", "no body section and no properties",
            new Message { ApplicationProperties = new ApplicationProperties { ["only"] = "headers" } });
    }

    private static void AnnotationCases()
    {
        Emit("annotations-header-full", "annotations", "full header with explicit values",
            new Message
            {
                Header = new Header { Durable = true, Priority = 9, Ttl = 60000, FirstAcquirer = true, DeliveryCount = 3 },
                Properties = Props("h1", null, null),
                BodySection = Payload("h"),
            });
        Emit("annotations-delivery-and-footer", "annotations", "delivery-annotations and footer maps",
            new Message
            {
                DeliveryAnnotations = new DeliveryAnnotations { [new Symbol("x-opt-delivery-hint")] = "hint" },
                Properties = Props("d1", null, null),
                BodySection = Payload("d"),
                Footer = new Footer { [new Symbol("x-opt-footer-check")] = 5U },
            });
        Emit("annotations-service-typed", "annotations", "service annotations with ulong, timestamp and string values",
            new Message
            {
                Properties = Props("m1", null, null),
                MessageAnnotations = new MessageAnnotations
                {
                    [new Symbol("x-opt-sequence-number")] = 4294967296UL,
                    [new Symbol("x-opt-enqueued-time")] = DateTime.UnixEpoch.AddMilliseconds(1704164645678),
                    [new Symbol("x-opt-locked-until")] = DateTime.UnixEpoch.AddMilliseconds(1704164705678),
                    [new Symbol("x-opt-scheduled-enqueue-time")] = DateTime.UnixEpoch.AddMilliseconds(1704164800000),
                    [new Symbol("x-opt-partition-key")] = "tenant-42",
                },
                BodySection = Payload("m"),
            });
    }

    private static void DescribedCases()
    {
        Emit("described-symbol-descriptor", "described", "application property with an unknown symbol-described value",
            WithProps(new ApplicationProperties { ["vendor"] = new DescribedValue(new Symbol("com.example:vendor-type"), "payload") }));
        Emit("described-ulong-descriptor", "described", "application property with an unknown ulong-described list",
            WithProps(new ApplicationProperties { ["vendor"] = new DescribedValue(0x0000000000000ABCUL, new List<object> { 1, "x" }) }));
        Emit("described-message-annotation", "described", "unknown described value in message annotations",
            new Message
            {
                Properties = Props("dv1", null, null),
                MessageAnnotations = new MessageAnnotations { [new Symbol("x-vendor-key")] = new DescribedValue(new Symbol("urn:example:kind"), 42UL) },
                BodySection = Payload("dv"),
            });
        Emit("described-amqp-value-body", "described", "amqp-value body holding an unknown described value",
            new Message
            {
                Properties = Props("dv2", null, null),
                BodySection = new AmqpValue { Value = new DescribedValue(new Symbol("urn:example:body"), 42) },
            });
    }

    private static void BatchCases()
    {
        var inner = new[]
        {
            Encode(new Message { Properties = Props(1UL, null, "alpha"), ApplicationProperties = new ApplicationProperties { ["sequence"] = 1, ["kind"] = "alpha" }, BodySection = Payload("first body") }),
            Encode(new Message { Properties = Props("two", Guid.Parse("00000000-0000-0000-0000-000000000002"), "beta"), ApplicationProperties = new ApplicationProperties { ["sequence"] = 2, ["kind"] = "beta" }, BodySection = Payload("a different body") }),
            Encode(new Message { Properties = Props(3UL, "corr-3", null), ApplicationProperties = new ApplicationProperties { ["sequence"] = 3, ["flag"] = true }, BodySection = new AmqpValue { Value = "last body" } }),
        };
        var batch = new DataList();
        foreach (var bytes in inner)
        {
            batch.Add(new Data { Binary = bytes });
        }
        BatchCase("batch-three-messages", "three messages in one batch transfer with mixed IDs and properties",
            new Amqp.Message { Format = BatchedMessageFormat, BodySection = batch }, inner);
        BatchCase("batch-single-data", "batch with one byte[] body (BatchDecoder single-binary branch)",
            new Amqp.Message { Format = BatchedMessageFormat, BodySection = new Data { Binary = inner[0] } }, [inner[0]]);
        BatchError("batch-error-empty-section", "batch containing an empty data section",
            new Amqp.Message { Format = BatchedMessageFormat, BodySection = Lists.Of(new Data { Binary = [] }) });
        BatchError("batch-error-malformed-inner", "batch containing a truncated inner message",
            new Amqp.Message { Format = BatchedMessageFormat, BodySection = Lists.Of(new Data { Binary = [0x00, 0x53, 0x70] }) });
        BatchError("batch-error-trailing-byte", "batch inner message followed by an extra byte",
            new Amqp.Message { Format = BatchedMessageFormat, BodySection = Lists.Of(new Data { Binary = [.. inner[0], 0x00] }) });
    }

    // Mirrors BatchDecoder in src/ServiceBusLite/BatchDecoder.cs at fee79f6, using AMQPNetLite for the messages.
    private static JsonObject LegacyBatch(Amqp.Message message, uint format)
    {
        if (format != BatchedMessageFormat)
        {
            throw new InvalidDataException("not a batch");
        }
        IEnumerable<byte[]> sections = message.BodySection switch
        {
            DataList dl => Lists.All(dl).Select(d => d.Binary),
            Data d => [d.Binary],
            _ => throw new InvalidDataException("The AMQP batch body must contain data sections."),
        };
        var messages = new JsonArray();
        foreach (var encoded in sections)
        {
            if (encoded is null || encoded.Length == 0)
            {
                throw new InvalidDataException("empty message");
            }
            var buffer = new ByteBuffer(encoded, 0, encoded.Length, encoded.Length);
            try
            {
                var decoded = Amqp.Message.Decode(buffer);
                if (decoded is null || buffer.Length != 0)
                {
                    throw new InvalidDataException("malformed message");
                }
                messages.Push(MessageCanon.FromLegacy(decoded));
            }
            catch (Exception exception) when (exception is AmqpException or ArgumentException or InvalidOperationException or IndexOutOfRangeException or IOException or InvalidCastException or OverflowException or FormatException)
            {
                throw new InvalidDataException("malformed message", exception);
            }
        }
        if (messages.Count == 0)
        {
            throw new InvalidDataException("no messages");
        }
        return new() { ["messages"] = messages };
    }

    // Spec-level batch: each data section holds a binary value that is itself a message.
    private static JsonObject SpecBatch(byte[] bytes)
    {
        var (outer, sections) = SpecMessage.Decode(bytes);
        if (outer["body"]!["kind"]!.GetValue<string>() != "data")
        {
            throw new InvalidDataException("batch body");
        }
        var messages = new JsonArray();
        foreach (var data in sections.Where(s => s.Name == "data"))
        {
            var (_, _, value) = new SpecReader(data.Bytes).Section();
            var payload = Convert.FromHexString(value["hex"]!.GetValue<string>());
            if (payload.Length == 0)
            {
                throw new InvalidDataException("empty message");
            }
            messages.Push(SpecMessage.Decode(payload).Message);
        }
        if (messages.Count == 0)
        {
            throw new InvalidDataException("no messages");
        }
        return new() { ["messages"] = messages };
    }

    private static void BatchCase(string id, string description, Amqp.Message outer, byte[][] inner)
    {
        var bytes = Encode(outer);
        var expectedMessages = new JsonArray();
        foreach (var item in inner)
        {
            expectedMessages.Push(MessageCanon.FromLegacy(Amqp.Message.Decode(new ByteBuffer(item, 0, item.Length, item.Length))));
        }
        var expected = new JsonObject { ["messages"] = expectedMessages };
        var legacy = LegacyBatch(Amqp.Message.Decode(new ByteBuffer(bytes, 0, bytes.Length, bytes.Length)), outer.Format);
        if (legacy.ToJsonString() != expected.ToJsonString())
        {
            throw new InvalidOperationException(id + ": legacy batch differs");
        }
        if (SpecBatch(bytes).ToJsonString() != expected.ToJsonString())
        {
            throw new InvalidOperationException(id + ": spec batch differs");
        }
        Add(new Case
        {
            Id = id,
            Category = "batch",
            Description = description,
            Kind = "batch",
            Bytes = bytes,
            Expected = expected,
            Legacy = "matches-expected",
        });
    }

    private static void BatchError(string id, string description, Amqp.Message outer)
    {
        var bytes = Encode(outer);
        var legacyFails = false;
        try
        {
            LegacyBatch(Amqp.Message.Decode(new ByteBuffer(bytes, 0, bytes.Length, bytes.Length)), outer.Format);
        }
        catch (Exception ex) when (ex is InvalidDataException or AmqpException or ArgumentException or IndexOutOfRangeException or InvalidOperationException or IOException or OverflowException or FormatException)
        {
            legacyFails = true;
        }
        if (!legacyFails)
        {
            throw new InvalidOperationException(id + ": legacy batch accepted invalid input");
        }
        var specFails = false;
        try
        {
            SpecBatch(bytes);
        }
        catch (InvalidDataException)
        {
            specFails = true;
        }
        if (!specFails)
        {
            throw new InvalidOperationException(id + ": spec batch accepted invalid input");
        }
        Add(new Case
        {
            Id = id,
            Category = "batch",
            Description = description,
            Kind = "batch",
            Bytes = bytes,
            Expected = new JsonObject { ["outcome"] = "error" },
            Legacy = "error",
        });
    }

    private static void MalformedCases()
    {
        var baseBytes = Encode(new Message
        {
            Properties = Props("trunc", null, "subject-text"),
            ApplicationProperties = new ApplicationProperties { ["k"] = "value-text" },
            BodySection = Payload("truncate-me"),
        });
        Malformed("malformed-truncated-body", "message cut inside the data section", baseBytes[..^4]);
        Malformed("malformed-truncated-property", "message cut inside a property string", baseBytes[..40]);
        Malformed("malformed-unknown-section", "section with an unknown described descriptor", [0x00, 0x53, 0x7f, 0x40]);
    }

    private static void Malformed(string id, string description, byte[] bytes)
    {
        if (!LegacyDecodeFails(bytes))
        {
            throw new InvalidOperationException(id + ": AMQPNetLite accepted malformed input");
        }
        var specFails = false;
        try
        {
            SpecMessage.Decode(bytes);
        }
        catch (InvalidDataException)
        {
            specFails = true;
        }
        if (!specFails)
        {
            throw new InvalidOperationException(id + ": spec reader accepted malformed input");
        }
        Add(new Case
        {
            Id = id,
            Category = "malformed",
            Description = description,
            Kind = "error",
            Bytes = bytes,
            Expected = new JsonObject { ["outcome"] = "error" },
            Legacy = "error",
        });
    }

    private static bool LegacyDecodeFails(byte[] bytes)
    {
        try
        {
            var m = Amqp.Message.Decode(new ByteBuffer(bytes, 0, bytes.Length, bytes.Length));
            _ = Encode(m);
            return false;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return true;
        }
    }

    private static void SizeCases()
    {
        Size("size-256k-exact", "encoded message exactly at the 256 KiB limit is accepted", MaxMessageSize, "accepted");
        Size("size-256k-plus-one", "encoded message one byte over the 256 KiB limit is rejected by size", MaxMessageSize + 1, "rejected-size");
    }

    private static void Size(string id, string description, int target, string outcome)
    {
        Amqp.Message Make(int size) => new()
        {
            Properties = Props("size-boundary", null, null),
            BodySection = new Data { Binary = Pattern(size) },
        };
        var n = target - Encode(Make(0)).Length;
        while (Encode(Make(n)).Length < target)
        {
            n++;
        }
        while (Encode(Make(n)).Length > target)
        {
            n--;
        }
        var bytes = Encode(Make(n));
        if (bytes.Length != target)
        {
            throw new InvalidOperationException(id + ": could not reach target size");
        }
        if (outcome == "accepted")
        {
            var legacy = Amqp.Message.Decode(new ByteBuffer(bytes, 0, bytes.Length, bytes.Length));
            var (spec, _) = SpecMessage.Decode(bytes);
            if (spec.ToJsonString() != MessageCanon.FromLegacy(legacy).ToJsonString())
            {
                throw new InvalidOperationException(id + ": boundary decode differs");
            }
        }
        Add(new Case
        {
            Id = id,
            Category = "size",
            Description = description + $"; body is {n} bytes of (i*31+7) & 0xff",
            Kind = "size-boundary",
            Bytes = bytes,
            Expected = new JsonObject { ["outcome"] = outcome, ["bodyLength"] = n, ["limitBytes"] = MaxMessageSize },
            Legacy = "matches-expected",
        });
    }

    private static byte[] Pattern(int n)
    {
        var bytes = new byte[n];
        for (var i = 0; i < n; i++)
        {
            bytes[i] = (byte)(i * 31 + 7);
        }
        return bytes;
    }
}

internal static class Lists
{
    public static IEnumerable<Data> All(DataList list)
    {
        for (var i = 0; i < list.Count; i++)
        {
            yield return list[i];
        }
    }

    public static DataList Of(params Data[] items)
    {
        var list = new DataList();
        foreach (var item in items)
        {
            list.Add(item);
        }
        return list;
    }
}

internal static class JsonArrays
{
    public static void Push(this JsonArray array, JsonNode? node) => array.Add(node);

    public static void Push(this JsonArray array, string text)
    {
        JsonNode node = JsonValue.Create(text)!;
        array.Add(node);
    }
}
