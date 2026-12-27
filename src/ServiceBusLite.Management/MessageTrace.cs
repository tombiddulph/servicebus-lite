using System.Text.Json.Serialization;

namespace ServiceBusLite.Management;

public enum MessageTraceResolution
{
    Resolved,
    Ambiguous,
    NotFound,
}

public enum TraceEvidenceKind
{
    CorrelationId,
    TraceId,
}

public enum TraceGapKind
{
    CaptureDisabled,
    HistoryEvicted,
    OriginMissing,
    EventsTruncated,
    RelatedTruncated,
    CandidatesTruncated,
}

public enum TraceNoteKind
{
    SharedIdDoesNotProveCausality,
    MissingCorrelationId,
    MissingTraceContext,
    NoRelatedSends,
    AmbiguousMatch,
    HistoryIncomplete,
}

/// <summary>
/// Bounded read-only query to trace an observed message across broker-observed copies, forwarding and settlements,
/// plus separate sends linked by retained correlation or W3C trace metadata.
/// </summary>
public sealed record MessageTraceQuery(
    Guid? BrokerInstanceId = null,
    string? EntityPath = null,
    [property: JsonNumberHandling(
        JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString
    )]
        long? SequenceNumber = null,
    Guid? PublicationId = null,
    string? MessageId = null,
    string? CorrelationId = null,
    string? TraceId = null,
    int MaxEvents = 100,
    int MaxRelated = 25,
    int MaxCandidates = 25,
    long? SnapshotPosition = null,
    long? SnapshotMissingThrough = null,
    long EventsAfter = 0,
    long RelatedAfter = 0
);

/// <summary>Retained metadata for a single broker-observed event (omits payloads and arbitrary application properties).</summary>
public sealed record MessageTraceEvent(
    [property: JsonNumberHandling(
        JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString
    )]
        long Position,
    DateTimeOffset TimestampUtc,
    string Result,
    string? EntityPath,
    string? SourceEntityPath,
    [property: JsonNumberHandling(
        JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString
    )]
        long? SequenceNumber,
    int? DeliveryAttempt,
    string? RuleName,
    Guid InstanceId,
    Guid? ParentInstanceId,
    Guid RootInstanceId,
    string? MessageId,
    string? CorrelationId,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? Subject = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? TraceId = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        string? TraceSource = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        string? FaultType = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        string? FaultRuleId = null
);

public sealed record TraceLinkEvidence(
    TraceEvidenceKind Kind,
    string Value,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? Source = null,
    string Explanation = ""
);

public sealed record MessageTraceSummary(
    Guid PublicationId,
    string? OriginEntityPath,
    [property: JsonNumberHandling(
        JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString
    )]
        long? OriginSequenceNumber,
    DateTimeOffset FirstObservedUtc,
    DateTimeOffset LastObservedUtc,
    string? MessageId,
    string? CorrelationId,
    string? Subject,
    string? TraceId,
    string? TraceSource,
    int EventCount,
    IReadOnlyList<string> Entities,
    IReadOnlyList<string> Outcomes
);

public sealed record RelatedMessageTrace(
    MessageTraceSummary Summary,
    IReadOnlyList<TraceLinkEvidence> Evidence,
    IReadOnlyList<MessageTraceEvent> Events,
    bool EventsTruncated = false,
    [property: JsonNumberHandling(
        JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString
    )]
        long FirstPosition = 0
);

public sealed record TraceGap(
    TraceGapKind Kind,
    string Message,
    [property: JsonNumberHandling(
        JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString
    )]
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        long? MissingThrough = null
);

public sealed record TraceNote(TraceNoteKind Kind, string Message);

public sealed record MessageTraceResult(
    Guid BrokerInstanceId,
    MessageTraceResolution Resolution,
    bool CaptureEnabled,
    [property: JsonNumberHandling(
        JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString
    )]
        long LatestPosition,
    [property: JsonNumberHandling(
        JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString
    )]
        long MissingThrough,
    MessageTraceSummary? Target,
    IReadOnlyList<MessageTraceEvent> BrokerObservedEvents,
    IReadOnlyList<RelatedMessageTrace> RelatedSends,
    IReadOnlyList<MessageTraceSummary> AmbiguousMatches,
    IReadOnlyList<TraceGap> Gaps,
    IReadOnlyList<TraceNote> Notes,
    bool EventsTruncated = false,
    bool RelatedTruncated = false,
    bool CandidatesTruncated = false,
    int RetainedEventCount = 0,
    int RetainedRelatedCount = 0
);
