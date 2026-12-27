using System.Text.Json.Serialization;

namespace ServiceBusLite.Management;

/// <summary>Local, bounded diagnostic snapshots. Event positions are scoped to one broker run.</summary>
public interface IActivityReader
{
    ActivityStatus GetActivityStatus();
    ActivityPage ReadActivity(ActivityQuery query);
    ConnectionActivity GetConnections();
    MissingEntitiesSnapshot GetMissingEntities();

    /// <summary>The captured body of one event, or null when consent was never granted, the body
    /// was oversized, or it expired, was cleared or belonged to a previous broker run.</summary>
    byte[]? ReadCapturedBody(Guid brokerInstanceId, long position);

    /// <summary>Traces an observed message across broker-observed copies, forwarding and settlements,
    /// and reports related separate sends linked by retained correlation or W3C trace metadata.</summary>
    MessageTraceResult TraceMessage(MessageTraceQuery query);

    /// <summary>Links a sampled dead-lettered message to its retained delivery attempts and settlements,
    /// distinguishing the original delivery from later redrives and flagging any missing history.</summary>
    DeadLetterDeliveryHistory GetDeadLetterDeliveryHistory(DeadLetterDeliveryQuery query);
}

public interface IActivityCapture
{
    void SetCapture(bool enabled);
    void ClearHistory();

    /// <summary>Explicit consent to retain bodies. Withdrawal drops captured bodies, not events.</summary>
    void SetBodyCapture(bool enabled);
}

public sealed record ActivityStatus(
    Guid BrokerInstanceId,
    long Latest,
    long MissingThrough,
    bool Enabled,
    bool CaptureBodies = false,
    int BodyByteBudget = 0
);

/// <summary>Newest first, up to 100 events. Through is inclusive. A publication includes its routed copies.</summary>
public sealed record ActivityQuery(
    Guid BrokerInstanceId,
    long Through,
    string Entity = "",
    string Result = "",
    string Id = "",
    Guid? Publication = null
);

public sealed record ActivityPage(IReadOnlyList<ActivityEvent> Events, long? NextThrough);

public sealed record ActivityEvent(
    [property: JsonNumberHandling(
        JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString
    )]
        long Position,
    DateTimeOffset TimestampUtc,
    string Result,
    string? EntityPath,
    [property: JsonNumberHandling(
        JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString
    )]
        long? SequenceNumber,
    int? DeliveryAttempt,
    string? RuleName,
    Guid InstanceId,
    Guid? ParentInstanceId,
    string? MessageId,
    string? CorrelationId,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        int? CapturedBodyBytes = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        string? FaultType = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        string? FaultRuleId = null
);

public sealed record ConnectionActivity(
    IReadOnlyList<ActivityConnection> Connections,
    int SessionCount,
    IReadOnlyList<ActivityLink> Links,
    bool IsTruncated
);

public sealed record ActivityConnection(
    long Id,
    string? ContainerIdHash,
    DateTimeOffset StartedUtc,
    DateTimeOffset LastActivityUtc,
    string? DisplayLabel = null
);

public sealed record ActivityLink(
    long Id,
    long? ConnectionId,
    long SessionId,
    string Role,
    string? EntityPath,
    DateTimeOffset LastActivityUtc,
    long DeliveryCount,
    bool? IsSession = null,
    long? Credit = null
);
