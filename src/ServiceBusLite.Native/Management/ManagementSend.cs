using System.Globalization;
using System.Text;
using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;

namespace ServiceBusLite;

internal static class ManagementSend
{
    private const string ScheduledEnqueueTimeKey = "x-opt-scheduled-enqueue-time";
    private static readonly UTF8Encoding Utf8 = new(false, true);

    internal static Broker.Message Create(SendRequest request)
    {
        if (request?.Destination?.Kind is not (EntityKind.Queue or EntityKind.Topic))
        {
            throw Invalid("Select a queue or topic.");
        }

        if (request.MessageId is { } id && (id.Length > 128 || string.IsNullOrWhiteSpace(id)))
        {
            throw Invalid("Message ID must contain 1 to 128 characters.");
        }

        if (request.ContentType is { } type && (type.Length == 0 || type.Any(c => c is < ' ' or > '~')))
        {
            throw Invalid("Invalid content type.");
        }

        if (request.SessionId is { } sessionId && (string.IsNullOrWhiteSpace(sessionId) || sessionId.Length > 128))
        {
            throw Invalid("Session ID must contain 1 to 128 characters.");
        }

        if (request.ReplyToSessionId is { } replyToSessionId &&
            (string.IsNullOrWhiteSpace(replyToSessionId) || replyToSessionId.Length > 128))
        {
            throw Invalid("Reply-to session ID must contain 1 to 128 characters.");
        }

        if (request.TimeToLive is { } ttl && (ttl.Ticks % TimeSpan.TicksPerMillisecond != 0 ||
            ttl.TotalMilliseconds is < 1 or >= uint.MaxValue))
        {
            throw Invalid("TTL must be between 1 and 4294967294 whole milliseconds.");
        }

        if (request.ScheduledFor is { } schedule && schedule.Offset != TimeSpan.Zero)
        {
            throw Invalid("Supply a UTC schedule.");
        }

        if (request.PartitionKey is { } partitionKey)
        {
            if (partitionKey.Length > 128)
            {
                throw Invalid("PartitionKey cannot exceed 128 characters.");
            }

            if (request.SessionId is { } requestedSessionId &&
                !string.Equals(partitionKey, requestedSessionId, StringComparison.Ordinal))
            {
                throw Invalid("PartitionKey must match SessionId when both are set.");
            }
        }

        // Bound allocations before encoding. The final check includes AMQP framing and generated fields.
        long size = request.Body.Length;
        void Count(string? text)
        {
            size += text is null ? 0 : Utf8.GetByteCount(text);
            if (size > AmqpMessageCodec.MaxMessageSize)
            {
                throw Invalid("Encoded message exceeds 256 KiB.");
            }
        }

        try
        {
            Count(request.MessageId);
            Count(request.CorrelationId);
            Count(request.Subject);
            Count(request.ContentType);
            Count(request.ReplyTo);
            Count(request.PartitionKey);
            Count(request.SessionId);
            Count(request.ReplyToSessionId);
            Dictionary<string, object?>? applicationProperties = null;
            if (request.ApplicationProperties is not null)
            {
                foreach (KeyValuePair<string, PropertyValue> pair in request.ApplicationProperties)
                {
                    var name = pair.Key;
                    var property = pair.Value;
                    if (string.IsNullOrWhiteSpace(name) || property is null)
                    {
                        throw Invalid("Invalid application property.");
                    }

                    // Decode adds these to the application map when inspecting a dead letter.
                    if (name is "DeadLetterReason" or "DeadLetterErrorDescription")
                    {
                        continue;
                    }

                    Count(name);
                    var value = Parse(property);
                    if (value is byte[] bytes)
                    {
                        size += bytes.Length;
                    }

                    Count(value is string or AmqpSymbol ? property.Value : null);
                    if (applicationProperties is null)
                    {
                        applicationProperties = [];
                    }

                    applicationProperties.Add(name, value);
                }
            }

            var messageId = request.MessageId ?? Guid.NewGuid().ToString("N");
            List<KeyValuePair<object?, object?>>? annotations = null;
            if (request.ScheduledFor is { } due)
            {
                annotations =
                [
                    new KeyValuePair<object?, object?>(
                        new AmqpSymbol(ScheduledEnqueueTimeKey),
                        DateTimeOffset.FromUnixTimeMilliseconds(due.ToUnixTimeMilliseconds()).UtcDateTime)
                ];
            }

            if (request.PartitionKey is { } requestedPartitionKey)
            {
                annotations ??= [];
                annotations.Add(new KeyValuePair<object?, object?>(
                    new AmqpSymbol("x-opt-partition-key"), requestedPartitionKey));
            }

            var content = new AmqpMessageContent
            {
                Header = request.TimeToLive is { } duration
                    ? new AmqpHeader { Ttl = (uint)duration.TotalMilliseconds }
                    : null,
                MessageAnnotations = annotations is null ? null : new AmqpAnnotationCollection(annotations),
                Properties = new AmqpProperties
                {
                    MessageId = messageId,
                    CorrelationId = request.CorrelationId,
                    Subject = request.Subject,
                    ContentType = request.ContentType is null ? null : new AmqpSymbol(request.ContentType),
                    ReplyTo = request.ReplyTo,
                    GroupId = request.SessionId,
                    ReplyToGroupId = request.ReplyToSessionId
                },
                ApplicationProperties = applicationProperties,
                Body = AmqpBody.FromData([request.Body.ToArray()])
            };

            byte[] encoded;
            try
            {
                encoded = AmqpMessageCodec.Encode(content);
            }
            catch (InvalidDataException)
            {
                throw Invalid("Encoded message exceeds 256 KiB.");
            }

            return AmqpMessageCodec.DecodeSingle(encoded);
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or OverflowException)
        {
            throw Invalid("Invalid message field or typed application property.");
        }
    }

    private static object? Parse(PropertyValue property)
    {
        if (property is { Type: "null", Value: null })
        {
            return null;
        }

        if (property.Value is not { } text || text.Length > 4 * ((AmqpMessageCodec.MaxMessageSize + 2) / 3))
        {
            throw Invalid("Missing or oversized application property value.");
        }

        var culture = CultureInfo.InvariantCulture;
        return property.Type switch
        {
            "string" => text,
            "symbol" when text.All(char.IsAscii) => new AmqpSymbol(text),
            "char" when text.Length == 1 && !char.IsSurrogate(text[0]) => text[0],
            "boolean" => bool.Parse(text),
            "byte" => sbyte.Parse(text, culture),
            "ubyte" => byte.Parse(text, culture),
            "short" => short.Parse(text, culture),
            "ushort" => ushort.Parse(text, culture),
            "int" => int.Parse(text, culture),
            "uint" => uint.Parse(text, culture),
            "long" => long.Parse(text, culture),
            "ulong" => ulong.Parse(text, culture),
            "float" when float.TryParse(text, NumberStyles.Float, culture, out var f) && float.IsFinite(f) => f,
            "double" when double.TryParse(text, NumberStyles.Float, culture, out var d) && double.IsFinite(d) => d,
            "uuid" => Guid.ParseExact(text, "D"),
            "binary" => Convert.FromBase64String(text),
            "decimal32" => DecimalBytes(text, 4),
            "decimal64" => DecimalBytes(text, 8),
            "decimal128" => DecimalBytes(text, 16),
            "timestamp" when Utc(text) is var time && time.Ticks % TimeSpan.TicksPerMillisecond == 0 => time,
            "com.microsoft:datetime-offset" => new DescribedType(new AmqpSymbol(property.Type), Utc(text).Ticks),
            _ => throw Invalid("Unsupported or invalid application property type or value.")
        };
    }

    private static AmqpDecimal DecimalBytes(string text, int length)
    {
        var bytes = Convert.FromBase64String(text);
        return bytes.Length == length ? new(bytes) : throw Invalid("Invalid AMQP decimal.");
    }

    private static DateTime Utc(string text) =>
        DateTimeOffset.ParseExact(text, ["yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFFzzz"],
            CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal).UtcDateTime;

    private static ManagementException Invalid(string message) => new(ManagementError.InvalidRequest, message);
}
