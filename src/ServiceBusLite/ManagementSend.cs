using System.Globalization;
using System.Text;
using Amqp;
using Amqp.Framing;
using Amqp.Types;
using ServiceBusLite.Management;

namespace ServiceBusLite;

internal static class ManagementSend
{
    private static readonly UTF8Encoding Utf8 = new(false, true);

    internal static Message Create(SendRequest request)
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

        if (request.TimeToLive is { } ttl && (ttl.Ticks % TimeSpan.TicksPerMillisecond != 0 ||
            ttl.TotalMilliseconds is < 1 or >= uint.MaxValue))
        {
            throw Invalid("TTL must be between 1 and 4294967294 whole milliseconds.");
        }

        if (request.ScheduledFor is { } schedule && schedule.Offset != TimeSpan.Zero)
        {
            throw Invalid("Supply a UTC schedule.");
        }

        // Bound allocations before encoding. The final check includes AMQP framing and generated fields.
        long size = request.Body.Length;
        void Count(string? text)
        {
            size += text is null ? 0 : Utf8.GetByteCount(text);
            if (size > AmqpHost.MaxMessageSize)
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
            var properties = new Properties();
            if (request.MessageId is not null)
            {
                properties.MessageId = request.MessageId;
            }

            if (request.CorrelationId is not null)
            {
                properties.CorrelationId = request.CorrelationId;
            }

            if (request.Subject is not null)
            {
                properties.Subject = request.Subject;
            }

            if (request.ContentType is not null)
            {
                properties.ContentType = request.ContentType;
            }

            if (request.ReplyTo is not null)
            {
                properties.ReplyTo = request.ReplyTo;
            }

            var message = new Message
            {
                Properties = properties,
                BodySection = new Data { Binary = request.Body.ToArray() }
            };
            if (request.TimeToLive is { } duration)
            {
                message.Header = new Header { Ttl = (uint)duration.TotalMilliseconds };
            }

            if (request.ScheduledFor is { } due)
            {
                message.MessageAnnotations = new MessageAnnotations
                {
                    [new Symbol("x-opt-scheduled-enqueue-time")] = DateTimeOffset.FromUnixTimeMilliseconds(due.ToUnixTimeMilliseconds()).UtcDateTime
                };
            }

            if (request.ApplicationProperties is not null)
            {
                foreach (var (name, property) in request.ApplicationProperties)
                {
                    if (string.IsNullOrWhiteSpace(name) || property is null)
                    {
                        throw Invalid("Invalid application property.");
                    }
                    // DecodeDelivery adds these to the application map when inspecting a dead letter.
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

                    Count(value is string or Symbol ? property.Value : null);
                    message.ApplicationProperties ??= new ApplicationProperties();
                    message.ApplicationProperties.Map.Add(name, value);
                }
            }
            return message;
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

        if (property.Value is not { } text || text.Length > 4 * ((AmqpHost.MaxMessageSize + 2) / 3))
        {
            throw Invalid("Missing or oversized application property value.");
        }

        var culture = CultureInfo.InvariantCulture;
        return property.Type switch
        {
            "string" => text,
            "symbol" when text.All(char.IsAscii) => new Symbol(text),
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
            "com.microsoft:datetime-offset" => new DescribedValue(new Symbol(property.Type), Utc(text).Ticks),
            _ => throw Invalid("Unsupported or invalid application property type or value.")
        };
    }

    private static Amqp.Types.Decimal DecimalBytes(string text, int length)
    {
        var bytes = Convert.FromBase64String(text);
        return bytes.Length == length ? new(bytes) : throw Invalid("Invalid AMQP decimal.");
    }

    private static DateTime Utc(string text) =>
        DateTimeOffset.ParseExact(text, ["yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFFzzz"],
            CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal).UtcDateTime;

    private static ManagementException Invalid(string message) => new(ManagementError.InvalidRequest, message);
}
