namespace ServiceBusLite.Broker.Routing;

public sealed class CorrelationFilter
{
    public string? CorrelationId { get; init; }
    public string? MessageId { get; init; }
    public string? To { get; init; }
    public string? ReplyTo { get; init; }
    public string? Subject { get; init; }
    public string? Label { get => Subject; init => Subject = value; }
    public string? SessionId { get; init; }
    public string? ReplyToSessionId { get; init; }
    public string? ContentType { get; init; }
    public IReadOnlyDictionary<string, object?> ApplicationProperties { get; init; }
        = new Dictionary<string, object?>();

    public bool Matches(
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties)
    {
        ArgumentNullException.ThrowIfNull(systemProperties);
        ArgumentNullException.ThrowIfNull(applicationProperties);

        return Matches(systemProperties, nameof(CorrelationId), CorrelationId)
            && Matches(systemProperties, nameof(MessageId), MessageId)
            && Matches(systemProperties, nameof(To), To)
            && Matches(systemProperties, nameof(ReplyTo), ReplyTo)
            && Matches(systemProperties, nameof(Subject), Subject)
            && Matches(systemProperties, nameof(SessionId), SessionId)
            && Matches(systemProperties, nameof(ReplyToSessionId), ReplyToSessionId)
            && Matches(systemProperties, nameof(ContentType), ContentType)
            && ApplicationProperties.All(pair =>
                applicationProperties.TryGetValue(pair.Key, out var value)
                && ValuesEqual(pair.Value, value));
    }

    private static bool Matches(
        IReadOnlyDictionary<string, object?> properties,
        string key,
        string? expected) =>
        expected is null || properties.TryGetValue(key, out var value) && Equals(expected, value);

    internal static bool ValuesEqual(object? expected, object? actual) =>
        expected is byte[] expectedBytes
            ? actual is byte[] actualBytes && expectedBytes.AsSpan().SequenceEqual(actualBytes)
            : Equals(expected, actual);
}
