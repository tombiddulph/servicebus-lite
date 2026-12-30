namespace ServiceBusLite.Broker.Routing;

public sealed class CorrelationFilter
{
    private static readonly Dictionary<string, object?> EmptyProperties = [];

    private IReadOnlyDictionary<string, object?> _applicationProperties = EmptyProperties;
    private KeyValuePair<string, object?>[] _applicationPropertiesArray = [];

    public string? CorrelationId { get; init; }
    public string? MessageId { get; init; }
    public string? To { get; init; }
    public string? ReplyTo { get; init; }
    public string? Subject { get; init; }
    public string? Label { get => Subject; init => Subject = value; }
    public string? SessionId { get; init; }
    public string? ReplyToSessionId { get; init; }
    public string? ContentType { get; init; }

    public IReadOnlyDictionary<string, object?> ApplicationProperties
    {
        get => _applicationProperties;
        init
        {
            ArgumentNullException.ThrowIfNull(value);
            _applicationProperties = value;
            if (value.Count == 0)
            {
                _applicationPropertiesArray = [];
            }
            else
            {
                var entries = new KeyValuePair<string, object?>[value.Count];
                int index = 0;
                foreach (KeyValuePair<string, object?> pair in value)
                {
                    entries[index++] = pair;
                }

                _applicationPropertiesArray = entries;
            }
        }
    }

    internal KeyValuePair<string, object?>[] ApplicationPropertyEntries => _applicationPropertiesArray;

    public bool Matches(
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties)
    {
        ArgumentNullException.ThrowIfNull(systemProperties);
        ArgumentNullException.ThrowIfNull(applicationProperties);

        if (!Matches(systemProperties, nameof(CorrelationId), CorrelationId)
            || !Matches(systemProperties, nameof(MessageId), MessageId)
            || !Matches(systemProperties, nameof(To), To)
            || !Matches(systemProperties, nameof(ReplyTo), ReplyTo)
            || !Matches(systemProperties, nameof(Subject), Subject)
            || !Matches(systemProperties, nameof(SessionId), SessionId)
            || !Matches(systemProperties, nameof(ReplyToSessionId), ReplyToSessionId)
            || !Matches(systemProperties, nameof(ContentType), ContentType))
        {
            return false;
        }

        if (_applicationProperties is Dictionary<string, object?> dict)
        {
            if (dict.Count == 0)
            {
                return true;
            }

            if (dict.Count == _applicationPropertiesArray.Length)
            {
                KeyValuePair<string, object?>[] entries = _applicationPropertiesArray;
                for (int i = 0; i < entries.Length; i++)
                {
                    KeyValuePair<string, object?> pair = entries[i];
                    if (!applicationProperties.TryGetValue(pair.Key, out object? value)
                        || !ValuesEqual(pair.Value, value))
                    {
                        return false;
                    }
                }

                return true;
            }

            foreach (KeyValuePair<string, object?> pair in dict)
            {
                if (!applicationProperties.TryGetValue(pair.Key, out object? value)
                    || !ValuesEqual(pair.Value, value))
                {
                    return false;
                }
            }

            return true;
        }

        KeyValuePair<string, object?>[] cached = _applicationPropertiesArray;
        if (cached.Length == _applicationProperties.Count)
        {
            for (int i = 0; i < cached.Length; i++)
            {
                KeyValuePair<string, object?> pair = cached[i];
                if (!applicationProperties.TryGetValue(pair.Key, out object? value)
                    || !ValuesEqual(pair.Value, value))
                {
                    return false;
                }
            }

            return true;
        }

        foreach (KeyValuePair<string, object?> pair in _applicationProperties)
        {
            if (!applicationProperties.TryGetValue(pair.Key, out object? value)
                || !ValuesEqual(pair.Value, value))
            {
                return false;
            }
        }

        return true;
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
