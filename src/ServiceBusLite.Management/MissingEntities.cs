using System.Text.Json.Serialization;

namespace ServiceBusLite.Management;

/// <summary>Operation that encountered a missing messaging entity.</summary>
public enum MissingEntityOperation
{
    AdminLookup,
    AdminCreate,
    AdminUpdate,
    AdminDelete,
    AmqpAttach,
    AmqpSenderAttach,
    AmqpReceiverAttach,
    AmqpManagementAttach,
    AmqpManagementRequest
}

/// <summary>Inferred messaging entity type for a missing-entity failure.</summary>
public enum MissingEntityType
{
    Unknown,
    Queue,
    Topic,
    Subscription
}

/// <summary>Grouped entity-not-found failure record for local startup diagnostics.</summary>
public sealed record MissingEntityReport(
    MissingEntityOperation Operation,
    MissingEntityType EntityType,
    string Target,
    DateTimeOffset FirstSeenUtc,
    DateTimeOffset LastSeenUtc,
    long Count,
    bool Resolved,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    DateTimeOffset? ResolvedAtUtc = null);

/// <summary>Bounded local snapshot of missing messaging entity failures.</summary>
public sealed record MissingEntitiesSnapshot(
    IReadOnlyList<MissingEntityReport> Items,
    bool IsTruncated,
    int Capacity);
