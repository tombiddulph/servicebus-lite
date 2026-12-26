using System.Text.Json.Serialization;

namespace ServiceBusLite.Management;

public enum DeadLetterHistoryStatus
{
    Complete,
    Partial,
    Unavailable
}

public enum DeadLetterHistoryGapKind
{
    CaptureDisabled,
    HistoryEvicted,
    OriginMissing,
    HistoryUnavailable,
    Truncated
}

public enum DeadLetterHistoryNoteKind
{
    CauseNotInferredFromCount,
    HistoryIncomplete,
    RedriveDistinguished,
    SeparateSendDistinguished
}

public enum DeadLetterDeliveryOrigin
{
    Original,
    Redrive,
    Unknown
}

public enum DeadLetterRelatedKind
{
    OriginalDelivery,
    PriorRedrive,
    LaterRedrive,
    SeparateSendSameMessageId
}

/// <summary>
/// Bounded read-only query linking a sampled dead-lettered message to its retained delivery attempts
/// and settlements without modifying the message or exposing lock tokens or bodies.
/// </summary>
public sealed record DeadLetterDeliveryQuery(
    string EntityPath,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long SequenceNumber,
    Guid? BrokerInstanceId = null,
    int MaxAttempts = 64,
    int MaxEvents = 100,
    int MaxRelated = 10);

/// <summary>
/// Bounded metadata describing the sampled dead-lettered message.
/// Explicitly omits lock tokens, message bodies, dead-letter descriptions, and arbitrary application properties.
/// </summary>
public sealed record DeadLetterSampleSummary(
    string EntityPath,
    string DeadLetterEntityPath,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long SequenceNumber,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long? OriginalSequenceNumber,
    DateTimeOffset? EnqueuedAtUtc,
    DateTimeOffset? DeadLetteredAtUtc,
    bool ExistsInDeadLetterQueue,
    int? DeadLetterDeliveryCount,
    int ObservedDeliveryAttempts,
    string? DeadLetterReason,
    bool DeadLetterReasonOmitted,
    string? MessageId,
    string? CorrelationId,
    string? Subject,
    Guid? InstanceId,
    Guid? ParentInstanceId,
    Guid? RootInstanceId,
    DeadLetterDeliveryOrigin Origin);

/// <summary>Single broker-observed metadata event for a dead-lettered message instance.</summary>
public sealed record DeadLetterTimelineEvent(
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long Position,
    DateTimeOffset TimestampUtc,
    string Outcome,
    string? EntityPath,
    string? SourceEntityPath,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long? SequenceNumber,
    int? DeliveryAttempt,
    string? RuleName,
    bool IsDeadLetterSubqueue);

/// <summary>
/// One broker-observed delivery attempt on the main entity for this specific message instance,
/// pairing delivery timestamp with lock renewals and observed settlement or expiry outcomes.
/// </summary>
public sealed record DeadLetterDeliveryAttempt(
    int AttemptNumber,
    DateTimeOffset? DeliveredAtUtc,
    DateTimeOffset? SettledAtUtc,
    string? Outcome,
    bool LockRenewed,
    int LockRenewalCount,
    bool LedToDeadLetter,
    IReadOnlyList<DeadLetterTimelineEvent> Events);

/// <summary>
/// Separate original delivery, redrive instance, or same-MessageId send distinguished from
/// the sampled dead-lettered message's own delivery attempts.
/// </summary>
public sealed record DeadLetterRelatedDelivery(
    DeadLetterRelatedKind Relationship,
    Guid InstanceId,
    string? EntityPath,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long? MainSequenceNumber,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long? DeadLetterSequenceNumber,
    DateTimeOffset FirstObservedUtc,
    DateTimeOffset LastObservedUtc,
    DateTimeOffset? DeadLetteredAtUtc,
    DateTimeOffset? RedrivenAtUtc,
    IReadOnlyList<DeadLetterDeliveryAttempt> Attempts,
    IReadOnlyList<string> Outcomes,
    bool AttemptsTruncated = false);

public sealed record DeadLetterHistoryGap(
    DeadLetterHistoryGapKind Kind,
    string Message,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    long? MissingThrough = null);

public sealed record DeadLetterHistoryNote(
    DeadLetterHistoryNoteKind Kind,
    string Message);

public sealed record DeadLetterDeliveryHistory(
    Guid BrokerInstanceId,
    DeadLetterHistoryStatus Status,
    bool CaptureEnabled,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long LatestPosition,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long MissingThrough,
    DeadLetterSampleSummary Sample,
    IReadOnlyList<DeadLetterDeliveryAttempt> Attempts,
    IReadOnlyList<DeadLetterTimelineEvent> Timeline,
    IReadOnlyList<DeadLetterRelatedDelivery> RelatedDeliveries,
    IReadOnlyList<DeadLetterHistoryGap> Gaps,
    IReadOnlyList<DeadLetterHistoryNote> Notes,
    bool AttemptsTruncated = false,
    bool TimelineTruncated = false,
    bool RelatedTruncated = false);
