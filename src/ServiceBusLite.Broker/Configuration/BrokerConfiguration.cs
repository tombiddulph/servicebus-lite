using System.Text.Json;

namespace ServiceBusLite.Broker.Configuration;

public sealed record BrokerConfiguration(
    string NamespaceName,
    IReadOnlyList<QueueConfiguration> Queues,
    IReadOnlyList<TopicConfiguration> Topics,
    LoggingConfiguration? Logging);

public sealed record LoggingConfiguration(string Type);

public static class AutoDeleteOnIdlePolicy
{
    public static readonly TimeSpan MinimumWindow = TimeSpan.FromMinutes(5);
    public static readonly TimeSpan Disabled = TimeSpan.MaxValue;
    // Some SDKs round-trip TimeSpan.MaxValue through millisecond-precision ISO-8601
    // strings (for example P10675199DT2H48M5.477539S). Treat durations effectively
    // equal to MaxValue as disabled so arithmetic cannot overflow DateTimeOffset.
    private static readonly TimeSpan DisabledTolerance = TimeSpan.FromSeconds(1);

    public static bool IsEnabled(TimeSpan? value) => value is { } duration && IsEnabled(duration);

    public static bool IsEnabled(TimeSpan value) => value < Disabled - DisabledTolerance;

    public static bool IsValid(TimeSpan value) => value >= MinimumWindow;
}

public sealed record QueueConfiguration(string Name, QueueProperties Properties);

public sealed record QueueProperties(
    bool? DeadLetteringOnMessageExpiration,
    TimeSpan? DefaultMessageTimeToLive,
    TimeSpan? DuplicateDetectionHistoryTimeWindow,
    TimeSpan? LockDuration,
    int? MaxDeliveryCount,
    bool? RequiresDuplicateDetection,
    bool? RequiresSession,
    string? ForwardDeadLetteredMessagesTo,
    string? ForwardTo,
    MessagingStatus Status = MessagingStatus.Active,
    TimeSpan? AutoDeleteOnIdle = null,
    bool? EnablePartitioning = null);

public sealed record TopicConfiguration(string Name, TopicProperties Properties, IReadOnlyList<SubscriptionConfiguration> Subscriptions);

public sealed record TopicProperties(
    TimeSpan? DefaultMessageTimeToLive,
    TimeSpan? DuplicateDetectionHistoryTimeWindow,
    bool? RequiresDuplicateDetection,
    MessagingStatus Status = MessagingStatus.Active,
    TimeSpan? AutoDeleteOnIdle = null,
    bool? EnablePartitioning = null);

public sealed record SubscriptionConfiguration(
    string Name,
    SubscriptionProperties Properties,
    IReadOnlyList<RuleConfiguration> Rules,
    bool CreateDefaultRuleWhenEmpty = true);

public sealed record SubscriptionProperties(
    bool? DeadLetteringOnMessageExpiration,
    TimeSpan? DefaultMessageTimeToLive,
    TimeSpan? LockDuration,
    int? MaxDeliveryCount,
    bool? RequiresSession,
    string? ForwardDeadLetteredMessagesTo,
    string? ForwardTo,
    MessagingStatus Status = MessagingStatus.Active,
    string? UserMetadata = null,
    bool? EnableBatchedOperations = null,
    bool? DeadLetteringOnFilterEvaluationExceptions = null,
    TimeSpan? AutoDeleteOnIdle = null);

public sealed record RuleConfiguration(string Name, RuleFilter Filter, string? ActionExpression);

public abstract record RuleFilter;

public sealed record CorrelationRuleFilter(
    string? CorrelationId,
    string? ContentType,
    string? Label,
    string? MessageId,
    string? ReplyTo,
    string? ReplyToSessionId,
    string? SessionId,
    string? To,
    IReadOnlyDictionary<string, JsonElement> Properties) : RuleFilter;

public sealed record SqlRuleFilter(string Expression) : RuleFilter;

public sealed class ConfigurationParseException : FormatException
{
    public ConfigurationParseException(string message, string path, Exception? innerException = null)
        : this(message, path, innerException, "SBLV001", null)
    {
    }

    internal ConfigurationParseException(string message, string path, Exception? innerException,
        string code, string? safePath)
        : base($"{message} (at {path})", innerException)
    {
        Path = path;
        DiagnosticCode = code;
        SafePath = safePath ?? path;
    }

    public string Path { get; }
    public string DiagnosticCode { get; }
    public string SafePath { get; }
}
