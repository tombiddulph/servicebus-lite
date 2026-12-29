using System.Buffers.Binary;
using System.Collections;
using System.Globalization;
using Microsoft.Azure.Amqp.Encoding;

namespace ServiceBusLite.Native.Codec;

/// <summary>Kinds of AMQP 1.0 message sections.</summary>
public enum AmqpSectionKind
{
    Header,
    DeliveryAnnotations,
    MessageAnnotations,
    Properties,
    ApplicationProperties,
    Data,
    AmqpSequence,
    AmqpValue,
    Footer,
}

/// <summary>Kind of AMQP message body section.</summary>
public enum AmqpBodyKind
{
    None,
    Data,
    AmqpSequence,
    AmqpValue,
}

/// <summary>Location of a section in the original canonical message bytes.</summary>
public readonly record struct AmqpSectionSpan(AmqpSectionKind Kind, int Offset, int Length);

/// <summary>
/// A raw AMQP decimal value. The original 4, 8 or 16 octets are retained so
/// decimal32/64/128 width and special values survive decoding.
/// </summary>
public readonly struct AmqpDecimal : IEquatable<AmqpDecimal>
{
    private readonly byte[]? _bytes;

    public AmqpDecimal(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length is not (4 or 8 or 16))
        {
            throw new ArgumentException("An AMQP decimal must contain 4, 8 or 16 octets.", nameof(bytes));
        }

        _bytes = bytes.ToArray();
    }

    /// <summary>Bit width of the decimal: 32, 64 or 128.</summary>
    public int Width => _bytes is null ? 0 : _bytes.Length * 8;

    /// <summary>The raw decimal octets in network byte order.</summary>
    public ReadOnlyMemory<byte> Bytes => _bytes ?? ReadOnlyMemory<byte>.Empty;

    /// <summary>Returns a defensive copy of the raw decimal octets.</summary>
    public byte[] ToArray() => _bytes is null ? [] : (byte[])_bytes.Clone();

    // Only accept the decimal128 representation emitted by Microsoft.Azure.Amqp.
    // Its general decoder can truncate a wider coefficient or wrap an excessive scale.
    // https://github.com/Azure/azure-amqp/blob/v2.7.5/Microsoft.Azure.Amqp/Amqp/Encoding/DecimalEncoding.cs
    internal bool TryGetSdkDecimal(out decimal value)
    {
        value = default;
        ReadOnlySpan<byte> bytes = Bytes.Span;
        if (bytes.Length != 16)
        {
            return false;
        }

        const int exponentBias = 6176;
        uint header = BinaryPrimitives.ReadUInt32BigEndian(bytes);
        // 2.7.5 writes exponent >> 9 in the first octet instead of >> 7.
        // For every CLR scale this yields 0x0c instead of 0x30. Accept only
        // those two prefixes, never an arbitrary exponent truncated to a byte.
        int prefix = (int)((header >> 24) & 0x7f);
        int scale = (exponentBias & 0x7f) - (int)((header >> 17) & 0x7f);
        // All 17 coefficient bits above the CLR's 96 bits must be clear.
        if (prefix is not (0x0c or 0x30) || scale is < 0 or > 28 || (header & 0x1ffff) != 0)
        {
            return false;
        }

        value = new decimal(
            BinaryPrimitives.ReadInt32BigEndian(bytes[12..]),
            BinaryPrimitives.ReadInt32BigEndian(bytes[8..]),
            BinaryPrimitives.ReadInt32BigEndian(bytes[4..]),
            (header & 0x80000000) != 0,
            (byte)scale
        );
        return true;
    }

    public bool Equals(AmqpDecimal other) =>
        _bytes is null
            ? other._bytes is null
            : other._bytes is not null && _bytes.AsSpan().SequenceEqual(other._bytes);

    public override bool Equals(object? obj) => obj is AmqpDecimal other && Equals(other);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.AddBytes(Bytes.Span);
        return hash.ToHashCode();
    }

    public override string ToString() =>
        _bytes is null ? "decimal(empty)" : $"decimal{Width}:{Convert.ToBase64String(_bytes)}";

    public static bool operator ==(AmqpDecimal left, AmqpDecimal right) => left.Equals(right);
    public static bool operator !=(AmqpDecimal left, AmqpDecimal right) => !left.Equals(right);
}

/// <summary>An AMQP array, including its element constructor.</summary>
public sealed class AmqpArray : IReadOnlyList<object?>
{
    public AmqpArray(byte elementFormatCode, object? elementDescriptor, IReadOnlyList<object?> items)
    {
        ArgumentNullException.ThrowIfNull(items);
        ElementFormatCode = elementFormatCode;
        ElementDescriptor = elementDescriptor;
        Items = items;
    }

    /// <summary>Format code used for each element value (not including descriptor).</summary>
    public byte ElementFormatCode { get; }

    /// <summary>Element descriptor when this is an array of described values; otherwise null.</summary>
    public object? ElementDescriptor { get; }

    /// <summary>Raw element values; <see cref="ElementDescriptor"/> applies to every item.</summary>
    public IReadOnlyList<object?> Items { get; }

    public int Count => Items.Count;

    public object? this[int index] => Items[index];

    public IEnumerator<object?> GetEnumerator() => Items.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}

/// <summary>Decoded AMQP header section fields and presence mask.</summary>
public sealed class AmqpHeader
{
    public bool? Durable { get; init; }
    public byte? Priority { get; init; }
    public uint? Ttl { get; init; }
    public bool? FirstAcquirer { get; init; }
    public uint? DeliveryCount { get; init; }

    /// <summary>Bit mask of non-null fields present in the header.</summary>
    public uint FieldMask { get; init; }

    public bool HasField(int index) => index is >= 0 and < 5 && (FieldMask & (1u << index)) != 0;
}

/// <summary>Decoded AMQP properties section with typed identifiers.</summary>
public sealed class AmqpProperties
{
    /// <summary>Typed message-id: string, ulong, Guid or byte[] (null when absent).</summary>
    public object? MessageId { get; init; }

    public byte[]? UserId { get; init; }
    public string? To { get; init; }
    public string? Subject { get; init; }
    public string? ReplyTo { get; init; }

    /// <summary>Typed correlation-id: string, ulong, Guid or byte[] (null when absent).</summary>
    public object? CorrelationId { get; init; }

    public AmqpSymbol? ContentType { get; init; }
    public AmqpSymbol? ContentEncoding { get; init; }
    public DateTime? AbsoluteExpiryTime { get; init; }
    public DateTime? CreationTime { get; init; }
    public string? GroupId { get; init; }
    public uint? GroupSequence { get; init; }
    public string? ReplyToGroupId { get; init; }

    /// <summary>Bit mask of non-null fields present in the properties section.</summary>
    public uint FieldMask { get; init; }

    public bool HasField(int index) => index is >= 0 and < 13 && (FieldMask & (1u << index)) != 0;
}

/// <summary>Decoded annotations or footer map with typed keys and convenient name lookup.</summary>
public sealed class AmqpAnnotationCollection : IReadOnlyDictionary<string, object?>
{
    private readonly Dictionary<string, object?> _byName;

    public AmqpAnnotationCollection(IEnumerable<KeyValuePair<object?, object?>> entries)
    {
        ArgumentNullException.ThrowIfNull(entries);
        var list = new List<KeyValuePair<object?, object?>>();
        var byName = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (KeyValuePair<object?, object?> entry in entries)
        {
            list.Add(entry);
            byName[FormatKey(entry.Key)] = entry.Value;
        }

        Entries = list;
        _byName = byName;
    }

    public static AmqpAnnotationCollection Empty { get; } = new([]);

    /// <summary>Original key/value pairs, preserving the key AMQP type.</summary>
    public IReadOnlyList<KeyValuePair<object?, object?>> Entries { get; }

    public object? this[string key] => _byName[key];

    public IEnumerable<string> Keys => _byName.Keys;
    public IEnumerable<object?> Values => _byName.Values;
    public int Count => _byName.Count;

    public bool ContainsKey(string key) => _byName.ContainsKey(key);
    public bool TryGetValue(string key, out object? value) => _byName.TryGetValue(key, out value);
    public IEnumerator<KeyValuePair<string, object?>> GetEnumerator() => _byName.GetEnumerator();
    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    internal static string FormatKey(object? key) => key switch
    {
        null => string.Empty,
        string text => text,
        AmqpSymbol symbol => symbol.Value ?? string.Empty,
        byte[] bytes => Convert.ToBase64String(bytes),
        IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture) ?? string.Empty,
        _ => key.ToString() ?? string.Empty,
    };
}

/// <summary>Decoded AMQP body sections.</summary>
public sealed class AmqpBody
{
    private readonly IReadOnlyList<byte[]> _data;
    private readonly IReadOnlyList<IReadOnlyList<object?>> _sequences;

    private AmqpBody(
        AmqpBodyKind kind,
        IReadOnlyList<byte[]> data,
        IReadOnlyList<IReadOnlyList<object?>> sequences,
        object? value)
    {
        Kind = kind;
        _data = data;
        _sequences = sequences;
        Value = value;
    }

    public static AmqpBody None { get; } = new(AmqpBodyKind.None, [], [], null);

    public AmqpBodyKind Kind { get; }

    /// <summary>Data sections for a data body, or an empty list for other kinds.</summary>
    public IReadOnlyList<byte[]> DataSections => _data;

    /// <summary>Combined bytes of all data sections.</summary>
    public ReadOnlyMemory<byte> DataBytes
    {
        get
        {
            if (_data.Count == 0)
            {
                return ReadOnlyMemory<byte>.Empty;
            }

            if (_data.Count == 1)
            {
                return _data[0];
            }

            var combined = new byte[_data.Sum(section => section.Length)];
            var offset = 0;
            foreach (byte[] section in _data)
            {
                section.CopyTo(combined, offset);
                offset += section.Length;
            }

            return combined;
        }
    }

    /// <summary>Sequence sections for an amqp-sequence body.</summary>
    public IReadOnlyList<IReadOnlyList<object?>> Sequences => _sequences;

    /// <summary>Typed value for an amqp-value body (may be null while Kind is AmqpValue).</summary>
    public object? Value { get; }

    public static AmqpBody FromData(IEnumerable<byte[]> sections)
    {
        ArgumentNullException.ThrowIfNull(sections);
        var copy = new List<byte[]>();
        foreach (byte[] section in sections)
        {
            ArgumentNullException.ThrowIfNull(section);
            copy.Add((byte[])section.Clone());
        }

        return new AmqpBody(AmqpBodyKind.Data, copy, [], null);
    }

    public static AmqpBody FromSequence(IEnumerable<IReadOnlyList<object?>> sequences)
    {
        ArgumentNullException.ThrowIfNull(sequences);
        var copy = new List<IReadOnlyList<object?>>();
        foreach (IReadOnlyList<object?> sequence in sequences)
        {
            ArgumentNullException.ThrowIfNull(sequence);
            copy.Add([.. sequence]);
        }

        return new AmqpBody(AmqpBodyKind.AmqpSequence, [], copy, null);
    }

    public static AmqpBody FromValue(object? value) =>
        new(AmqpBodyKind.AmqpValue, [], [], value);

    internal static AmqpBody FromOwnedData(List<byte[]> sections) =>
        new(AmqpBodyKind.Data, sections, [], null);

    internal static AmqpBody FromOwnedSequences(List<IReadOnlyList<object?>> sequences) =>
        new(AmqpBodyKind.AmqpSequence, [], sequences, null);
}

/// <summary>Typed, owned view of one AMQP 1.0 message.</summary>
public sealed class AmqpEnvelope
{
    public ReadOnlyMemory<byte> RawBytes { get; init; }
    public IReadOnlyList<AmqpSectionSpan> Sections { get; init; } = [];
    public AmqpHeader? Header { get; init; }
    public AmqpAnnotationCollection? DeliveryAnnotations { get; init; }
    public AmqpAnnotationCollection? MessageAnnotations { get; init; }
    public AmqpProperties? Properties { get; init; }
    public IReadOnlyDictionary<string, object?>? ApplicationProperties { get; init; }
    public AmqpBody Body { get; init; } = AmqpBody.None;
    public AmqpAnnotationCollection? Footer { get; init; }

    public bool HasHeader => Header is not null;
    public bool HasDeliveryAnnotations => DeliveryAnnotations is not null;
    public bool HasMessageAnnotations => MessageAnnotations is not null;
    public bool HasProperties => Properties is not null;
    public bool HasApplicationProperties => ApplicationProperties is not null;
    public bool HasBody => Body.Kind != AmqpBodyKind.None;
    public bool HasFooter => Footer is not null;

    public object? MessageId => Properties?.MessageId;
    public object? CorrelationId => Properties?.CorrelationId;
    public string? Subject => Properties?.Subject;
    public string? ContentType => Properties?.ContentType?.Value;
    public string? SessionId => Properties?.GroupId;

    public string? PartitionKey =>
        MessageAnnotations is { } annotations &&
        annotations.TryGetValue("x-opt-partition-key", out object? value) &&
        value is string partitionKey
            ? partitionKey
            : null;

    public TimeSpan? TimeToLive =>
        Header?.Ttl is > 0 and < uint.MaxValue ? TimeSpan.FromMilliseconds(Header.Ttl.Value) : null;

    public ReadOnlyMemory<byte> GetSectionBytes(AmqpSectionSpan span)
    {
        if (span.Offset < 0 || span.Length < 0 || span.Offset > RawBytes.Length - span.Length)
        {
            throw new ArgumentOutOfRangeException(nameof(span));
        }

        return RawBytes.Slice(span.Offset, span.Length);
    }

    /// <summary>Returns a deep copy of the message with private canonical bytes.</summary>
    public AmqpEnvelope Clone() => AmqpMessageParser.Parse(RawBytes.ToArray());

    /// <summary>
    /// System property names used by the management envelope reader. Only fields
    /// encoded in the original list are included, except delivery-count which is
    /// included with its default when <paramref name="includeHeaderDefaults"/> is true.
    /// </summary>
    public IReadOnlyDictionary<string, object?> GetSystemProperties(bool includeHeaderDefaults = true)
    {
        var fields = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (Header is { } header)
        {
            AddIfPresent(fields, header.FieldMask, 0, "durable", header.Durable);
            AddIfPresent(fields, header.FieldMask, 1, "priority", header.Priority);
            AddIfPresent(fields, header.FieldMask, 2, "ttl", header.Ttl);
            AddIfPresent(fields, header.FieldMask, 3, "first-acquirer", header.FirstAcquirer);
            AddIfPresent(fields, header.FieldMask, 4, "delivery-count", header.DeliveryCount);
        }

        if (includeHeaderDefaults && !fields.ContainsKey("delivery-count"))
        {
            fields["delivery-count"] = Header?.DeliveryCount ?? 0u;
        }

        if (Properties is { } properties)
        {
            AddIfPresent(fields, properties.FieldMask, 0, "message-id", properties.MessageId);
            AddIfPresent(fields, properties.FieldMask, 1, "user-id", properties.UserId);
            AddIfPresent(fields, properties.FieldMask, 2, "to", properties.To);
            AddIfPresent(fields, properties.FieldMask, 3, "subject", properties.Subject);
            AddIfPresent(fields, properties.FieldMask, 4, "reply-to", properties.ReplyTo);
            AddIfPresent(fields, properties.FieldMask, 5, "correlation-id", properties.CorrelationId);
            AddIfPresent(fields, properties.FieldMask, 6, "content-type", properties.ContentType);
            AddIfPresent(fields, properties.FieldMask, 7, "content-encoding", properties.ContentEncoding);
            AddIfPresent(fields, properties.FieldMask, 8, "absolute-expiry-time", properties.AbsoluteExpiryTime);
            AddIfPresent(fields, properties.FieldMask, 9, "creation-time", properties.CreationTime);
            AddIfPresent(fields, properties.FieldMask, 10, "group-id", properties.GroupId);
            AddIfPresent(fields, properties.FieldMask, 11, "group-sequence", properties.GroupSequence);
            AddIfPresent(fields, properties.FieldMask, 12, "reply-to-group-id", properties.ReplyToGroupId);
        }

        return fields;
    }

    /// <summary>System property dictionary used by subscription rule matching.</summary>
    public IReadOnlyDictionary<string, object?> GetRoutingSystemProperties()
    {
        var fields = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (Properties is { } properties)
        {
            AddNonEmpty(fields, "MessageId", AmqpMessageCodec.StringIdentifier(properties.MessageId));
            AddNonEmpty(fields, "To", properties.To);
            AddNonEmpty(fields, "ReplyTo", properties.ReplyTo);
            AddNonEmpty(fields, "CorrelationId", AmqpMessageCodec.StringIdentifier(properties.CorrelationId));
            if (properties.ContentType is { Value: { } contentType })
            {
                fields["ContentType"] = contentType;
            }

            AddNonEmpty(fields, "Subject", properties.Subject);
            AddNonEmpty(fields, "Label", properties.Subject);
            AddNonEmpty(fields, "SessionId", properties.GroupId);
            AddNonEmpty(fields, "ReplyToSessionId", properties.ReplyToGroupId);
        }

        AddNonEmpty(fields, "PartitionKey", PartitionKey);
        if (MessageAnnotations is { } annotations)
        {
            if (annotations.TryGetValue("x-opt-via-partition-key", out object? viaValue) &&
                viaValue is string viaPartitionKey)
            {
                AddNonEmpty(fields, "ViaPartitionKey", viaPartitionKey);
            }

            if (annotations.TryGetValue("x-opt-scheduled-enqueue-time", out object? scheduledValue) &&
                scheduledValue is not null)
            {
                DateTime scheduledEnqueueTimeUtc = scheduledValue switch
                {
                    DateTime dateTime => new DateTimeOffset(dateTime).UtcDateTime,
                    DateTimeOffset dateTimeOffset => dateTimeOffset.UtcDateTime,
                    _ => throw new InvalidDataException("Invalid scheduled enqueue time.")
                };
                fields["ScheduledEnqueueTimeUtc"] = scheduledEnqueueTimeUtc;
            }
        }

        return fields;
    }

    public bool TryGetDeadLetterInfo(out string? reason, out string? description)
    {
        reason = null;
        description = null;
        if (ApplicationProperties is not { } properties)
        {
            return false;
        }

        if (properties.TryGetValue(AmqpMessageCodec.DeadLetterReasonProperty, out object? value) && value is string text)
        {
            reason = text;
        }

        if (properties.TryGetValue(AmqpMessageCodec.DeadLetterErrorDescriptionProperty, out object? detail) && detail is string detailText)
        {
            description = detailText;
        }

        return reason is not null || description is not null;
    }

    private static void AddIfPresent(
        Dictionary<string, object?> fields,
        uint mask,
        int index,
        string name,
        object? value)
    {
        if ((mask & (1u << index)) != 0)
        {
            fields[name] = value;
        }
    }

    private static void AddNonEmpty(Dictionary<string, object?> fields, string name, string? value)
    {
        if (!string.IsNullOrEmpty(value))
        {
            fields[name] = value;
        }
    }
}

/// <summary>Content used to encode a new AMQP message.</summary>
public sealed class AmqpMessageContent
{
    public AmqpHeader? Header { get; init; }
    public AmqpAnnotationCollection? DeliveryAnnotations { get; init; }
    public AmqpAnnotationCollection? MessageAnnotations { get; init; }
    public AmqpProperties? Properties { get; init; }
    public IReadOnlyDictionary<string, object?>? ApplicationProperties { get; init; }
    public AmqpBody? Body { get; init; }
    public AmqpAnnotationCollection? Footer { get; init; }
}
