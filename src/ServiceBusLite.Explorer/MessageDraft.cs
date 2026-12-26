using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Xml;
using System.Xml.Linq;
using ServiceBusLite.Management;

namespace ServiceBusLite.Explorer;

internal sealed class MessageDraft
{
    public const int MaxBytes = 256 * 1024;
    public const int MaxCount = 100;
    public const int MaxRate = 100;
    public const int MaxSessionIdLength = 128;
    public static readonly string[] PropertyTypes = ["string", "boolean", "int", "long", "double", "float",
        "byte", "ubyte", "short", "ushort", "uint", "ulong", "uuid", "timestamp", "binary", "char", "symbol",
        "decimal32", "decimal64", "decimal128", "com.microsoft:datetime-offset", "null"];
    private static readonly UTF8Encoding Utf8 = new(false, true);
    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true, NewLine = "\n" };

    public string Body = "";
    public string Format = "Text";
    public string? ContentType, Subject, CorrelationId, ReplyTo, MessageId, SessionId, ReplyToSessionId;
    public bool UseMessageId;
    public decimal? TtlSeconds;
    public DateTime? ScheduleUtc;
    public int? Count = 1;
    public int? Rate = 10;
    public bool Substitute;
    public readonly List<Property> Properties = [];

    public sealed class Property(string name = "", string type = "string", string? value = "")
    {
        public string Name = name;
        public string Type = type;
        public string? Value = value;
    }

    public MessageDraft(MessageDetail? source)
    {
        if (source is null)
        {
            return;
        }

        Load(source.Body.Span, source.Summary.ContentType);
        Subject = source.Summary.Subject;
        CorrelationId = source.Summary.CorrelationId;
        MessageId = source.Summary.MessageId;
        ReplyTo = source.SystemProperties.GetValueOrDefault("reply-to")?.Value;
        SessionId = source.SystemProperties.GetValueOrDefault("group-id")?.Value;
        ReplyToSessionId = source.SystemProperties.GetValueOrDefault("reply-to-group-id")?.Value;
        if (uint.TryParse(source.SystemProperties.GetValueOrDefault("ttl")?.Value, out var ttl)
            && ttl is > 0 and < uint.MaxValue)
        {
            TtlSeconds = ttl / 1000m;
        }

        foreach (var (name, property) in source.ApplicationProperties)
        {
            // The peek decoder adds the broker's DLQ diagnostics to this map.
            if (name is "DeadLetterReason" or "DeadLetterErrorDescription")
            {
                continue;
            }

            Properties.Add(new(name, property.Type, property.Value));
        }
    }

    public void Load(ReadOnlySpan<byte> bytes, string? contentType)
    {
        ContentType = contentType;
        try
        {
            Body = Utf8.GetString(bytes);
            if (contentType != "application/octet-stream" && !Body.Any(c => char.IsControl(c) && c is not ('\r' or '\n' or '\t')))
            {
                Format = contentType?.Split(';')[0].ToLowerInvariant() switch
                {
                    "application/json" => "JSON",
                    "application/xml" or "text/xml" => "XML",
                    _ => "Text"
                };
                return;
            }
        }
        catch (DecoderFallbackException) { }
        Format = "Base64";
        Body = Convert.ToBase64String(bytes);
    }

    public void ChangeFormat(string? format)
    {
        if (format is null)
        {
            return;
        }

        static string DefaultType(string mode) => mode switch
        {
            "JSON" => "application/json",
            "XML" => "application/xml",
            "Base64" => "application/octet-stream",
            _ => "text/plain"
        };
        if (string.IsNullOrEmpty(ContentType) || ContentType == DefaultType(Format))
        {
            ContentType = DefaultType(format);
        }

        Format = format;
    }

    public void FormatBody(bool minify) => Body = ValidateBody(Body, format: true, minify);

    private string ValidateBody(string text, bool format, bool minify = false)
    {
        if (format && Utf8.GetByteCount(text) > 16 * 1024)
        {
            throw new FormatException("Formatting is limited to 16 KiB. You can still send the original body.");
        }

        try
        {
            if (Format == "JSON")
            {
                using var document = JsonDocument.Parse(text, new() { MaxDepth = 32 });
                if (format)
                {
                    return JsonSerializer.Serialize(document.RootElement, minify ? JsonSerializerOptions.Default : JsonOptions);
                }
            }
            else if (Format == "XML")
            {
                using var reader = XmlReader.Create(new StringReader(text), new XmlReaderSettings
                {
                    DtdProcessing = DtdProcessing.Prohibit,
                    XmlResolver = null,
                    MaxCharactersInDocument = MaxBytes
                });
                if (format)
                {
                    var document = XDocument.Load(reader);
                    if (document.Descendants().Any(e => e.Ancestors().Skip(32).Any()))
                    {
                        throw new XmlException();
                    }

                    return document.ToString().ReplaceLineEndings("\n");
                }
                while (reader.Read())
                {
                    if (reader.Depth > 32)
                    {
                        throw new XmlException();
                    }
                }
            }
            return text;
        }
        catch (Exception ex) when (ex is JsonException or XmlException or InvalidOperationException)
        {
            throw new FormatException($"Invalid {Format}. Use at most 32 levels and no XML document types.");
        }
    }

    public SendRequest Prepare(EntityId destination, DateTimeOffset now, int counter = 1,
        bool requiresSession = false)
    {
        if (destination.Kind is not (EntityKind.Queue or EntityKind.Topic))
        {
            throw new FormatException("Choose a queue or topic.");
        }

        if (Count is null or < 1 or > MaxCount)
        {
            throw new FormatException($"Repeat count must be between 1 and {MaxCount}.");
        }

        if (Rate is null or < 1 or > MaxRate)
        {
            throw new FormatException($"Messages per second must be between 1 and {MaxRate}.");
        }

        if (UseMessageId && (string.IsNullOrWhiteSpace(MessageId) || MessageId.Length > 128))
        {
            throw new FormatException("Enter a message ID or generate one per send.");
        }

        if (TtlSeconds is { } ttl && (ttl is <= 0 or > 4294967.294m || ttl % 0.001m != 0))
        {
            throw new FormatException("TTL must be positive, in whole milliseconds, up to 4294967.294 seconds.");
        }

        DateTimeOffset? schedule = ScheduleUtc is { } utc ? DateTime.SpecifyKind(utc, DateTimeKind.Utc) : null;
        if (schedule <= now)
        {
            throw new FormatException("Choose a schedule in the future (UTC).");
        }

        var guid = Guid.NewGuid();
        string Expand(string text) => !Substitute ? text : text
            .Replace("{{counter}}", counter.ToString(CultureInfo.InvariantCulture))
            .Replace("{{guid}}", guid.ToString("D"))
            .Replace("{{utc}}", now.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture));
        string? Optional(string? value) => string.IsNullOrEmpty(value) ? null : Expand(value);
        var sessionId = Optional(SessionId);
        var replyToSessionId = Optional(ReplyToSessionId);
        if (requiresSession && string.IsNullOrWhiteSpace(sessionId))
        {
            throw new FormatException("Enter a session ID for this session-enabled queue.");
        }

        if (sessionId is not null &&
            (string.IsNullOrWhiteSpace(sessionId) || sessionId.Length > MaxSessionIdLength))
        {
            throw new FormatException($"Session ID must contain 1 to {MaxSessionIdLength} characters.");
        }

        if (replyToSessionId is not null &&
            (string.IsNullOrWhiteSpace(replyToSessionId) || replyToSessionId.Length > MaxSessionIdLength))
        {
            throw new FormatException($"Reply-to session ID must contain 1 to {MaxSessionIdLength} characters.");
        }

        byte[] body;
        if (Format == "Base64")
        {
            try { body = Convert.FromBase64String(Body); }
            catch (FormatException) { throw new FormatException("Invalid Base64 body."); }
        }
        else
        {
            body = Utf8.GetBytes(ValidateBody(Expand(Body), format: false));
        }

        if (body.Length >= MaxBytes)
        {
            throw new FormatException("The body must leave room for headers within 256 KiB.");
        }

        var properties = new Dictionary<string, PropertyValue>();
        foreach (var property in Properties)
        {
            var value = property.Type == "null" ? null : Expand(property.Value ?? "");
            if (string.IsNullOrWhiteSpace(property.Name) || !properties.TryAdd(property.Name, new(property.Type, value)))
            {
                throw new FormatException("Each application property needs a unique, non-blank name.");
            }
        }

        return new(destination, body, properties, UseMessageId ? MessageId : guid.ToString("N"), Optional(CorrelationId),
            Optional(Subject), string.IsNullOrEmpty(ContentType) ? null : ContentType, Optional(ReplyTo),
            TtlSeconds is { } seconds ? TimeSpan.FromMilliseconds((long)(seconds * 1000)) : null, schedule,
            sessionId, replyToSessionId);
    }
}
