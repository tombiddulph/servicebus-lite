using System.Text.Json.Serialization;

namespace ServiceBusLite.Management;

/// <summary>Local, bounded diagnostic snapshots. Event positions are scoped to one broker run.</summary>
public interface IActivityReader
{
    ActivityStatus GetActivityStatus();
    ActivityPage ReadActivity(ActivityQuery query);
    ConnectionActivity GetConnections();
}

public interface IActivityCapture
{
    void SetCapture(bool enabled);
    void ClearHistory();
}

public sealed record ActivityStatus(Guid BrokerInstanceId, long Latest, long MissingThrough, bool Enabled);

/// <summary>Newest first, up to 100 events. Through is inclusive. A publication includes its routed copies.</summary>
public sealed record ActivityQuery(Guid BrokerInstanceId, long Through, string Entity = "", string Result = "",
    string Id = "", Guid? Publication = null);

public sealed record ActivityPage(IReadOnlyList<ActivityEvent> Events, long? NextThrough);

public sealed record ActivityEvent(
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long Position, DateTimeOffset TimestampUtc, string Result, string? EntityPath,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long? SequenceNumber, int? DeliveryAttempt, string? RuleName,
    Guid InstanceId, Guid? ParentInstanceId, string? MessageId, string? CorrelationId);

public sealed record ConnectionActivity(IReadOnlyList<ActivityConnection> Connections, int SessionCount,
    IReadOnlyList<ActivityLink> Links, bool IsTruncated);

public sealed record ActivityConnection(long Id, string? ContainerIdHash, DateTimeOffset StartedUtc, DateTimeOffset LastActivityUtc);

public sealed record ActivityLink(long Id, long? ConnectionId, long SessionId, string Role, string? EntityPath,
    DateTimeOffset LastActivityUtc, long DeliveryCount);
