using System.Text.Json.Serialization;

namespace ServiceBusLite.Management;

public enum Subqueue { Main, DeadLetter }
public enum DeliveryState { Active, Locked, Deferred, Scheduled }

public sealed record MessageKey(EntityId Entity, Subqueue Subqueue,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long SequenceNumber);

/// <summary>FromSequence is inclusive. Use the server's NextSequence for subsequent pages.</summary>
public sealed record MessageQuery(EntityId Entity, Subqueue Subqueue = Subqueue.Main,
    DeliveryState? State = null,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long FromSequence = 0, int Limit = 100)
{
    /// <summary>Optional display projection, bounded like the Explorer's comma-separated input.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string[]? PropertyNames { get; init; }

    public bool HasValidPropertyNames() =>
        PropertyNames is null
        || (
            PropertyNames.Length is >= 1 and <= 3
            && PropertyNames.All(name => !string.IsNullOrWhiteSpace(name) && name.Length <= 120)
            && PropertyNames.Sum(name => name.Length) + PropertyNames.Length - 1 <= 120
            && PropertyNames.Distinct(StringComparer.Ordinal).Count() == PropertyNames.Length
        );
}

public sealed record MessagePage(IReadOnlyList<MessageSummary> Items,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long? NextSequence = null);

public sealed record MessageSummary(MessageKey Key, DeliveryState State, DateTimeOffset EnqueuedAt,
    int DeliveryCount, int EncodedSize, string? MessageId = null, string? CorrelationId = null,
    string? Subject = null, string? ContentType = null, DateTimeOffset? ExpiresAt = null,
    DateTimeOffset? LockedUntil = null, DateTimeOffset? ScheduledFor = null, string? DeadLetterReason = null)
{
    /// <summary>Display text only. Missing keys are absent; explicit nulls remain null.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public IReadOnlyDictionary<string, string?>? PropertyValues { get; init; }
}

/// <summary>AMQP type name and invariant text, or base64 for binary. Missing keys remain absent.</summary>
public sealed record PropertyValue(string Type, string? Value);

/// <summary>
/// Data sections are concatenated in wire order, including zero-length sections in DataSectionLengths.
/// Other body kinds are none, value:string (UTF-8), value:binary, or AMQP-encoded value or sequence.
/// </summary>
public sealed record MessageDetail(MessageSummary Summary, ReadOnlyMemory<byte> Body,
    IReadOnlyDictionary<string, PropertyValue> SystemProperties,
    IReadOnlyDictionary<string, PropertyValue> ApplicationProperties,
    IReadOnlyDictionary<string, PropertyValue> Annotations,
    string? DeadLetterDescription = null, string BodyKind = "data", IReadOnlyList<int>? DataSectionLengths = null)
{
    [JsonIgnore] public Guid? PublicationId { get; init; }

    [JsonIgnore]
    public string? DeadLetterSource =>
        Annotations.TryGetValue("x-opt-deadletter-source", out PropertyValue? value) &&
        value.Type == "string"
            ? value.Value
            : null;
}
