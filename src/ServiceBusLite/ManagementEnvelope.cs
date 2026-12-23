using System.Globalization;
using Amqp;
using Amqp.Framing;
using Amqp.Types;
using ServiceBusLite.Management;

namespace ServiceBusLite;

internal static class ManagementEnvelope
{
    internal static MessageDetail Decode(MessageSummary summary, Broker.MessageSnapshot row)
    {
        try
        {
            if (row.Payload is not { Length: > 0 } payload)
            {
                throw new InvalidDataException();
            }

            var stored = new Broker.Message
            {
                Payload = payload,
                DeadLetterReason = row.DeadLetterReason,
                DeadLetterDescription = row.DeadLetterDescription
            };
            var received = new Broker.ReceivedMessage(stored, row.SequenceNumber, row.DeliveryCount,
                row.EnqueuedTime, row.ExpiresAt, row.State, lockToken: null, row.LockedUntil);
            using var message = AmqpHost.DecodeDelivery(received, peek: true);
            var system = SystemProperties(message);
            // The snapshot omits the per-message TTL that distinguishes explicit expiry from queue defaults on peek.
            if (row.ExpiresAt is { } expiry && message.Header.Ttl is > 0 and < uint.MaxValue)
            {
                system["absolute-expiry-time"] = Property(expiry.UtcDateTime);
            }

            summary = summary with
            {
                MessageId = summary.MessageId ?? system.GetValueOrDefault("message-id")?.Value,
                CorrelationId = summary.CorrelationId ?? system.GetValueOrDefault("correlation-id")?.Value,
                Subject = summary.Subject ?? message.Properties?.Subject,
                ContentType = summary.ContentType ?? message.Properties?.ContentType?.ToString()
            };
            var (body, kind, lengths) = Body(message);
            return new(summary, body, system, PropertiesOf(message.ApplicationProperties),
                PropertiesOf(message.MessageAnnotations), row.DeadLetterDescription, kind, lengths)
            {
                PublicationId = row.PublicationId
            };
        }
        catch (Exception ex) when (ex is not (OutOfMemoryException or OperationCanceledException))
        {
            throw new ManagementException(ManagementError.Unavailable, "The stored message could not be decoded.");
        }
    }

    private static Dictionary<string, PropertyValue> SystemProperties(Message message)
    {
        var fields = new Dictionary<string, PropertyValue>();
        var h = message.Header;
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

        fields["delivery-count"] = Property(h.DeliveryCount);
        if (message.Properties is not { } p)
        {
            return fields;
        }

        if (p.HasField(0))
        {
            fields["message-id"] = Property(p.GetMessageId());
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
            fields["correlation-id"] = Property(p.GetCorrelationId());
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

    private static Dictionary<string, PropertyValue> PropertiesOf(DescribedMap? section)
    {
        var fields = new Dictionary<string, PropertyValue>();
        if (section is null)
        {
            return fields;
        }

        foreach (var (key, value) in section.Map)
        {
            var name = Convert.ToString(key, CultureInfo.InvariantCulture)!;
            if (section is MessageAnnotations && (name.Equals("lock-token", StringComparison.OrdinalIgnoreCase)
                || name.Equals("x-opt-lock-token", StringComparison.OrdinalIgnoreCase)
                || name.Equals("com.microsoft:lock-token", StringComparison.OrdinalIgnoreCase)))
            {
                continue;
            }

            fields.Add(name, Property(value));
        }
        return fields;
    }

    internal static PropertyValue Property(object? value) => value switch
    {
        null => new("null", null),
        string text => new("string", text),
        Symbol symbol => new("symbol", symbol.ToString()),
        bool flag => new("boolean", flag ? "true" : "false"),
        byte[] bytes => new("binary", Convert.ToBase64String(bytes)),
        Guid id => new("uuid", id.ToString("D")),
        DateTime time => new("timestamp", time.ToString("O", CultureInfo.InvariantCulture)),
        Amqp.Types.Decimal number => new($"decimal{number.Bytes.Length * 8}", Convert.ToBase64String(number.Bytes)),
        DescribedValue { Descriptor: Symbol descriptor, Value: long ticks }
            when descriptor.ToString() == "com.microsoft:datetime-offset" =>
            new("com.microsoft:datetime-offset", new DateTimeOffset(ticks, TimeSpan.Zero).ToString("O", CultureInfo.InvariantCulture)),
        DescribedValue described => new(Convert.ToString(described.Descriptor, CultureInfo.InvariantCulture)!, Property(described.Value).Value),
        Map => new("map", Convert.ToBase64String(Encode(value).Span)),
        Array => new("array", Convert.ToBase64String(Encode(value).Span)),
        System.Collections.IList => new("list", Convert.ToBase64String(Encode(value).Span)),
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
    internal static byte[]? CapturedBody(Message message)
    {
        try
        {
            var (bytes, kind, _) = Body(message);
            return kind is "data" or "value:string" ? bytes.ToArray() : null;
        }
        catch (InvalidDataException)
        {
            return null;
        }
    }

    private static (ReadOnlyMemory<byte> Bytes, string Kind, int[]? Lengths) Body(Message message)
    {
        switch (message.BodySection)
        {
            case null:
                return (default, "none", null);
            case Data data:
                var bytes = data.Binary;
                return (bytes, "data", [bytes.Length]);
            case DataList sections:
                var lengths = new int[sections.Count];
                for (var i = 0; i < sections.Count; i++)
                {
                    lengths[i] = sections[i].Buffer.Length;
                }

                var body = new byte[lengths.Sum()];
                var offset = 0;
                for (var i = 0; i < sections.Count; i++)
                {
                    var buffer = sections[i].Buffer;
                    buffer.Buffer.AsSpan(buffer.Offset, buffer.Length).CopyTo(body.AsSpan(offset));
                    offset += buffer.Length;
                }
                return (body, "data", lengths);
            case AmqpValue { Value: string text }:
                return (System.Text.Encoding.UTF8.GetBytes(text), "value:string", null);
            case AmqpValue { Value: byte[] binary }:
                return (binary, "value:binary", null);
            case AmqpValue value:
                return (Encode(value.Value), "value", null);
            case AmqpSequence sequence:
                return (Encode(sequence.List), "sequence", null);
            default:
                throw new InvalidDataException();
        }
    }

    private static ReadOnlyMemory<byte> Encode(object? value)
    {
        var buffer = new ByteBuffer(128, true);
        Encoder.WriteObject(buffer, value);
        return buffer.Buffer.AsMemory(buffer.Offset, buffer.Length);
    }
}
