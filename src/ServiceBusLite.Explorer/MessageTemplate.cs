using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using ServiceBusLite.Management;

namespace ServiceBusLite.Explorer;

// Only portable send fields belong here. A loaded template always starts at one send.
internal sealed record MessageTemplate(int Version, string DestinationKind, string DestinationName,
    string Format, string Body, Dictionary<string, PropertyValue> ApplicationProperties,
    string? MessageId = null, string? CorrelationId = null, string? Subject = null, string? ContentType = null,
    string? ReplyTo = null, decimal? TtlSeconds = null, DateTimeOffset? ScheduledFor = null, bool Substitute = false,
    string? SessionId = null, string? ReplyToSessionId = null)
{
    public const int MaxBytes = 512 * 1024;
    private static readonly JsonSerializerOptions Options = new()
    {
        MaxDepth = 8,
        AllowDuplicateProperties = false,
        RespectNullableAnnotations = true,
        RespectRequiredConstructorParameters = true,
        UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
        WriteIndented = true
    };

    public static byte[] Export(MessageDraft draft, SendRequest first)
    {
        var template = new MessageTemplate(1, first.Destination.Kind.ToString(), first.Destination.Name,
            draft.Format, draft.Body, draft.Properties.ToDictionary(p => p.Name,
                p => new PropertyValue(p.Type, p.Type == "null" ? null : p.Value ?? "")),
            draft.UseMessageId ? draft.MessageId : null, draft.CorrelationId, draft.Subject, draft.ContentType,
            draft.ReplyTo, draft.TtlSeconds, first.ScheduledFor, draft.Substitute, draft.SessionId,
            draft.ReplyToSessionId);
        template.Validate(first);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(template, Options);
        if (bytes.Length > MaxBytes)
        {
            throw new FormatException("The template exceeds 512 KiB.");
        }

        return bytes;
    }

    public static MessageDraft Import(ReadOnlySpan<byte> json, EntityId destination)
    {
        if (json.Length > MaxBytes)
        {
            throw new FormatException("The template exceeds 512 KiB.");
        }

        MessageTemplate template;
        try { template = JsonSerializer.Deserialize<MessageTemplate>(json, Options) ?? throw new JsonException(); }
        catch (JsonException) { throw new FormatException("Invalid template JSON. Use a version 1 template."); }
        if (template.Version != 1 || template.Format is not ("Text" or "JSON" or "XML" or "Base64")
            || template.ScheduledFor is { Offset.Ticks: not 0 } || template.ApplicationProperties.Count > 128)
        {
            throw new FormatException("Invalid template version, format, UTC schedule or property count.");
        }

        if (template.DestinationKind != destination.Kind.ToString()
            || !destination.Name.Equals(template.DestinationName, StringComparison.OrdinalIgnoreCase))
        {
            throw new FormatException("Template destination does not match the selected queue or topic.");
        }

        var draft = new MessageDraft(null)
        {
            Body = template.Body,
            Format = template.Format,
            ContentType = template.ContentType,
            Subject = template.Subject,
            ReplyTo = template.ReplyTo,
            CorrelationId = template.CorrelationId,
            SessionId = template.SessionId,
            ReplyToSessionId = template.ReplyToSessionId,
            UseMessageId = template.MessageId is not null,
            MessageId = template.MessageId,
            TtlSeconds = template.TtlSeconds,
            ScheduleUtc = template.ScheduledFor?.UtcDateTime,
            Substitute = template.Substitute
        };
        foreach (var (name, property) in template.ApplicationProperties)
        {
            if (property is null || (property.Type == "null") != (property.Value is null))
            {
                throw new FormatException("Invalid template property.");
            }

            draft.Properties.Add(new(name, property.Type, property.Value));
        }
        template.Validate(draft.Prepare(destination, DateTimeOffset.UtcNow));
        return draft;
    }

    private void Validate(SendRequest first)
    {
        if (ApplicationProperties.Count > 128 || ContentType is { Length: > 256 }
            || ContentType?.Any(c => c is < ' ' or > '~') == true
            || Subject?.Length > 4096 || ReplyTo?.Length > 4096 || CorrelationId?.Length > 4096
            || SessionId?.Length > MessageDraft.MaxSessionIdLength
            || ReplyToSessionId?.Length > MessageDraft.MaxSessionIdLength)
        {
            throw new FormatException("Invalid or oversized template fields.");
        }

        var bytes = first.Body.Length;
        foreach (var (name, value) in first.ApplicationProperties!)
        {
            if (name.Length > 4096 || ApplicationProperties[name].Value?.Length > 4096
                || name.ToLowerInvariant() is "deadletterreason" or "deadlettererrordescription"
                    or "lock-token" or "x-opt-lock-token" or "com.microsoft:lock-token"
                || !ValidValue(value))
            {
                throw new FormatException("Invalid template property name, type or value.");
            }

            bytes += Encoding.UTF8.GetByteCount(name);
            if (value.Type is "string" or "symbol")
            {
                bytes += Encoding.UTF8.GetByteCount(value.Value!);
            }
        }
        if (bytes >= MessageDraft.MaxBytes)
        {
            throw new FormatException("The template message must fit within 256 KiB.");
        }
    }

    private static bool ValidValue(PropertyValue property)
    {
        var text = property.Value;
        var culture = CultureInfo.InvariantCulture;
        return property.Type switch
        {
            "null" => text is null,
            "string" => true,
            "symbol" => text!.All(char.IsAscii),
            "char" => text is { Length: 1 } && !char.IsSurrogate(text[0]),
            "boolean" => bool.TryParse(text, out _),
            "byte" => sbyte.TryParse(text, culture, out _),
            "ubyte" => byte.TryParse(text, culture, out _),
            "short" => short.TryParse(text, culture, out _),
            "ushort" => ushort.TryParse(text, culture, out _),
            "int" => int.TryParse(text, culture, out _),
            "uint" => uint.TryParse(text, culture, out _),
            "long" => long.TryParse(text, culture, out _),
            "ulong" => ulong.TryParse(text, culture, out _),
            "float" => float.TryParse(text, NumberStyles.Float, culture, out var f) && float.IsFinite(f),
            "double" => double.TryParse(text, NumberStyles.Float, culture, out var d) && double.IsFinite(d),
            "uuid" => Guid.TryParseExact(text, "D", out _),
            "timestamp" or "com.microsoft:datetime-offset" => DateTimeOffset.TryParseExact(text,
                ["yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFFzzz"],
                culture, DateTimeStyles.AssumeUniversal, out var time)
                && (property.Type != "timestamp" || time.Ticks % TimeSpan.TicksPerMillisecond == 0),
            "binary" or "decimal32" or "decimal64" or "decimal128" =>
                Convert.TryFromBase64String(text!, new byte[text!.Length], out var length)
                && (property.Type == "binary" || property.Type == $"decimal{length * 8}"),
            _ => false
        };
    }
}
