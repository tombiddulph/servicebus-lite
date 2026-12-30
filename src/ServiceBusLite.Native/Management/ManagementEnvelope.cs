using System.Buffers;
using System.Collections;
using System.Globalization;
using System.Text;
using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;

namespace ServiceBusLite;

internal static class ManagementEnvelope
{
    private const string SequenceNumberKey = "x-opt-sequence-number";
    private const string EnqueuedTimeKey = "x-opt-enqueued-time";
    private const string LockedUntilKey = "x-opt-locked-until";
    private const string DeadLetterReasonProperty = "DeadLetterReason";
    private const string DeadLetterErrorDescriptionProperty = "DeadLetterErrorDescription";

    internal static MessageDetail Decode(MessageSummary summary, Broker.MessageSnapshot row)
    {
        try
        {
            if (row.Payload is not { Length: > 0 } payload)
            {
                throw new InvalidDataException();
            }

            AmqpEnvelope message = AmqpMessageCodec.DecodeEnvelope(payload);
            var system = SystemProperties(message, row);
            // The snapshot omits the per-message TTL that distinguishes explicit expiry from queue defaults on peek.
            if (row.ExpiresAt is { } expiry && message.Header?.Ttl is > 0 and < uint.MaxValue)
            {
                system["absolute-expiry-time"] = Property(expiry.UtcDateTime);
            }

            summary = summary with
            {
                MessageId = summary.MessageId ?? system.GetValueOrDefault("message-id")?.Value,
                CorrelationId = summary.CorrelationId ?? system.GetValueOrDefault("correlation-id")?.Value,
                Subject = summary.Subject ?? message.Properties?.Subject,
                ContentType = summary.ContentType ?? message.Properties?.ContentType?.Value
            };
            var (body, kind, lengths) = Body(message);
            return new(summary, body, system, ApplicationProperties(message, row),
                Annotations(message, row), row.DeadLetterDescription, kind, lengths)
            {
                PublicationId = row.PublicationId
            };
        }
        catch (Exception ex) when (ex is not (OutOfMemoryException or OperationCanceledException))
        {
            throw new ManagementException(ManagementError.Unavailable, "The stored message could not be decoded.");
        }
    }

    private static Dictionary<string, PropertyValue> SystemProperties(AmqpEnvelope message, Broker.MessageSnapshot row)
    {
        var fields = new Dictionary<string, PropertyValue>();
        if (message.Header is { } h)
        {
            if (h.HasField(0))
            {
                fields["durable"] = Property(h.Durable);
            }

            if (h.HasField(1))
            {
                fields["priority"] = Property(h.Priority);
            }

            if (h.HasField(2))
            {
                fields["ttl"] = Property(h.Ttl);
            }

            if (h.HasField(3))
            {
                fields["first-acquirer"] = Property(h.FirstAcquirer);
            }
        }

        fields["delivery-count"] = Property((uint)Math.Max(0, row.DeliveryCount - 1));
        if (message.Properties is not { } p)
        {
            return fields;
        }

        if (p.HasField(0))
        {
            fields["message-id"] = Property(p.MessageId);
        }

        if (p.HasField(1))
        {
            fields["user-id"] = Property(p.UserId);
        }

        if (p.HasField(2))
        {
            fields["to"] = Property(p.To);
        }

        if (p.HasField(3))
        {
            fields["subject"] = Property(p.Subject);
        }

        if (p.HasField(4))
        {
            fields["reply-to"] = Property(p.ReplyTo);
        }

        if (p.HasField(5))
        {
            fields["correlation-id"] = Property(p.CorrelationId);
        }

        if (p.HasField(6))
        {
            fields["content-type"] = Property(p.ContentType);
        }

        if (p.HasField(7))
        {
            fields["content-encoding"] = Property(p.ContentEncoding);
        }

        if (p.HasField(8))
        {
            fields["absolute-expiry-time"] = Property(p.AbsoluteExpiryTime);
        }

        if (p.HasField(9))
        {
            fields["creation-time"] = Property(p.CreationTime);
        }

        if (p.HasField(10))
        {
            fields["group-id"] = Property(p.GroupId);
        }

        if (p.HasField(11))
        {
            fields["group-sequence"] = Property(p.GroupSequence);
        }

        if (p.HasField(12))
        {
            fields["reply-to-group-id"] = Property(p.ReplyToGroupId);
        }

        return fields;
    }

    // Routing metadata may lose AMQP type information on restart or retain pre-encoding
    // SQL action values. Read the canonical section used by explicit inspection.
    internal static IReadOnlyDictionary<string, string?> Project(Broker.Message message, string[] names,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        try
        {
            return Project(message, names, AmqpMessageParser.ReadApplicationProperties(message.PayloadMemory.Span));
        }
        catch (Exception ex) when (ex is not (OutOfMemoryException or OperationCanceledException))
        {
            throw new ManagementException(ManagementError.Unavailable, "The stored message could not be decoded.");
        }
    }

    private static Dictionary<string, string?> Project(Broker.Message message, string[] names,
        Dictionary<string, object?>? properties)
    {
        var fields = new Dictionary<string, string?>(StringComparer.Ordinal);
        foreach (var name in names)
        {
            object? value;
            if (name == DeadLetterReasonProperty && message.DeadLetterReason is { } reason)
            {
                value = reason;
            }
            else if (name == DeadLetterErrorDescriptionProperty && message.DeadLetterReason is not null &&
                message.DeadLetterDescription is { } description)
            {
                value = description;
            }
            else if (properties is null || !properties.TryGetValue(name, out value))
            {
                continue;
            }

            var text = value switch
            {
                // 192 bytes produce the first 256 base64 characters.
                byte[] bytes when bytes.Length > 192 => Convert.ToBase64String(bytes, 0, 192) + "…",
                _ => Property(value).Value,
            };
            fields[name] = text is { Length: > 256 }
                ? text[..(char.IsHighSurrogate(text[255]) ? 255 : 256)] + "…"
                : text;
        }
        return fields;
    }

    private static Dictionary<string, PropertyValue> ApplicationProperties(
        AmqpEnvelope message,
        Broker.MessageSnapshot row)
    {
        Dictionary<string, object?>? properties = null;
        if (message.ApplicationProperties is { Count: > 0 } existing)
        {
            properties = new Dictionary<string, object?>(existing, StringComparer.Ordinal);
        }

        if (row.DeadLetterReason is { } reason)
        {
            if (properties is null)
            {
                properties = [];
            }

            properties[DeadLetterReasonProperty] = reason;
            if (row.DeadLetterDescription is { } description)
            {
                properties[DeadLetterErrorDescriptionProperty] = description;
            }
        }

        var fields = new Dictionary<string, PropertyValue>();
        if (properties is null)
        {
            return fields;
        }

        foreach (KeyValuePair<string, object?> property in properties)
        {
            fields.Add(property.Key, Property(property.Value));
        }

        return fields;
    }

    private static Dictionary<string, PropertyValue> Annotations(AmqpEnvelope message, Broker.MessageSnapshot row)
    {
        var entries = new List<KeyValuePair<object?, object?>>();
        if (message.MessageAnnotations is { } existing)
        {
            entries.AddRange(existing.Entries);
        }

        AddOrReplace(entries, new AmqpSymbol(SequenceNumberKey), row.SequenceNumber);
        AddOrReplace(entries, new AmqpSymbol(EnqueuedTimeKey), row.EnqueuedTime.UtcDateTime);
        if (row.LockedUntil is { } lockedUntil)
        {
            AddOrReplace(entries, new AmqpSymbol(LockedUntilKey), lockedUntil.UtcDateTime);
        }

        var fields = new Dictionary<string, PropertyValue>();
        foreach (KeyValuePair<object?, object?> entry in entries)
        {
            var name = KeyName(entry.Key);
            if (name.Equals("lock-token", StringComparison.OrdinalIgnoreCase)
                || name.Equals("x-opt-lock-token", StringComparison.OrdinalIgnoreCase)
                || name.Equals("com.microsoft:lock-token", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            fields.Add(name, Property(entry.Value));
        }

        return fields;
    }

    private static void AddOrReplace(
        List<KeyValuePair<object?, object?>> entries,
        AmqpSymbol key,
        object? value)
    {
        for (var index = 0; index < entries.Count; index++)
        {
            if (entries[index].Key is AmqpSymbol existing &&
                string.Equals(existing.Value, key.Value, StringComparison.Ordinal))
            {
                entries[index] = new KeyValuePair<object?, object?>(key, value);
                return;
            }
        }

        entries.Add(new KeyValuePair<object?, object?>(key, value));
    }

    private static string KeyName(object? key) => key switch
    {
        AmqpSymbol symbol => symbol.Value ?? string.Empty,
        _ => Convert.ToString(key, CultureInfo.InvariantCulture) ?? string.Empty
    };

    internal static PropertyValue Property(object? value) => value switch
    {
        null => new("null", null),
        string text => new("string", text),
        AmqpSymbol symbol => new("symbol", symbol.Value),
        bool flag => new("boolean", flag ? "true" : "false"),
        byte[] bytes => new("binary", Convert.ToBase64String(bytes)),
        Guid id => new("uuid", id.ToString("D")),
        DateTime time => new("timestamp", time.ToString("O", CultureInfo.InvariantCulture)),
        DateTimeOffset time => new("com.microsoft:datetime-offset", time.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture)),
        decimal number => new("decimal", number.ToString(CultureInfo.InvariantCulture)),
        AmqpDecimal number => new($"decimal{number.Width}", Convert.ToBase64String(number.Bytes.Span)),
        DescribedType { Descriptor: AmqpSymbol descriptor, Value: long ticks }
            when descriptor.Value == "com.microsoft:datetime-offset" && ticks >= 0 && ticks <= DateTimeOffset.MaxValue.Ticks =>
            Property(new DateTimeOffset(ticks, TimeSpan.Zero)),
        DescribedType described => new(
            described.Descriptor is AmqpSymbol symbol
                ? symbol.Value ?? string.Empty
                : Convert.ToString(described.Descriptor, CultureInfo.InvariantCulture)!,
            Property(described.Value).Value),
        AmqpMap => new("map", Convert.ToBase64String(Encode(value).Span)),
        AmqpArray => new("array", Convert.ToBase64String(Encode(value).Span)),
        IList => new("list", Convert.ToBase64String(Encode(value).Span)),
        _ => new(value switch
        {
            byte => "ubyte",
            sbyte => "byte",
            short => "short",
            ushort => "ushort",
            int => "int",
            uint => "uint",
            long => "long",
            ulong => "ulong",
            float => "float",
            double => "double",
            char => "char",
            _ => throw new InvalidDataException()
        }, Convert.ToString(value, CultureInfo.InvariantCulture))
    };

    /// <summary>Decoded body for optional diagnostics capture, or null for unsupported body kinds.</summary>
    internal static byte[]? CapturedBody(AmqpEnvelope envelope)
    {
        try
        {
            var (bytes, kind, _) = Body(envelope);
            return kind is "data" or "value:string" ? bytes.ToArray() : null;
        }
        catch (InvalidDataException)
        {
            return null;
        }
    }

    /// <summary>Decoded body for optional diagnostics capture, or null for unsupported or corrupt payloads.</summary>
    internal static byte[]? CapturedBody(Broker.Message message)
    {
        try
        {
            return CapturedBody(AmqpMessageCodec.DecodeEnvelope(message.PayloadMemory));
        }
        catch (Exception ex) when (ex is not (OutOfMemoryException or OperationCanceledException))
        {
            return null;
        }
    }

    private static (ReadOnlyMemory<byte> Bytes, string Kind, int[]? Lengths) Body(AmqpEnvelope message)
    {
        switch (message.Body.Kind)
        {
            case AmqpBodyKind.None:
                return (default, "none", null);
            case AmqpBodyKind.Data:
                var sections = message.Body.DataSections;
                var lengths = new int[sections.Count];
                for (var index = 0; index < sections.Count; index++)
                {
                    lengths[index] = sections[index].Length;
                }

                return (message.Body.DataBytes, "data", lengths);
            case AmqpBodyKind.AmqpValue:
                return message.Body.Value switch
                {
                    string text => (Encoding.UTF8.GetBytes(text), "value:string", null),
                    byte[] binary => (binary, "value:binary", null),
                    var value => (Encode(value), "value", null)
                };
            case AmqpBodyKind.AmqpSequence:
                var sequences = message.Body.Sequences;
                return sequences.Count == 0
                    ? (Encode(new List<object?>()), "sequence", null)
                    : (Encode(sequences[^1]), "sequence", null);
            default:
                throw new InvalidDataException();
        }
    }

    private static ReadOnlyMemory<byte> Encode(object? value)
    {
        var buffer = new ArrayBufferWriter<byte>(128);
        AmqpEncoder.WriteValue(buffer, value);
        return buffer.WrittenSpan.ToArray();
    }
}
