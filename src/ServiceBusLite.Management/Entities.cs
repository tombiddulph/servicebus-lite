namespace ServiceBusLite.Management;

public sealed record BrokerSummary(
    bool Ready,
    string Version,
    string StorageMode,
    DateTimeOffset StartedAt,
    int? LocalAmqpPort = null,
    bool? ConfigFile = null,
    int? MaxSqlLength = null,
    int? MaxSqlExpressions = null,
    int? LocalAdminPort = null,
    bool AdminHttps = false,
    BrokerClockMode ClockMode = BrokerClockMode.System,
    DateTimeOffset? BrokerUtcNow = null
);

public enum EntityKind
{
    Queue,
    Topic,
    Subscription,
}

/// <summary>InstanceId changes when an entity is recreated or the broker restarts.</summary>
public sealed record EntityId(EntityKind Kind, string Name, Guid InstanceId, string? Topic = null);

public sealed record EntitySummary(
    EntityId Id,
    bool ConfigurationOwned,
    bool CanEdit,
    bool CanSend,
    bool CanReceive,
    EntitySettings? Settings = null,
    bool RequiresSession = false,
    string? ForwardTo = null,
    string? ForwardDeadLetteredMessagesTo = null
);

/// <summary>Null values leave stored settings unchanged. Status names are case-sensitive and depend on the entity kind.</summary>
public sealed record EntitySettings(
    TimeSpan? DefaultTimeToLive = null,
    int? MaxDeliveryCount = null,
    TimeSpan? LockDuration = null,
    bool? DeadLetterOnExpiration = null,
    string? Status = null
);

/// <summary>Subscriptions are scoped to one parent topic. The continuation is opaque to callers.</summary>
public sealed record EntityQuery(
    EntityKind Kind,
    EntityId? Parent = null,
    string? Search = null,
    string? Continuation = null,
    int Limit = 100,
    bool ExactName = false
);

public sealed record EntityPage(IReadOnlyList<EntitySummary> Items, string? Continuation = null);

/// <summary>Main delivery states are disjoint. DeadLetter counts the separate dead-letter store.</summary>
public sealed record MessageCounts(
    int Active,
    int Locked,
    int Deferred,
    int Scheduled,
    int DeadLetter,
    DateTimeOffset ObservedAt,
    int? AttachedReceivers = null,
    int? SessionReceivers = null,
    long? AvailableCredit = null,
    DateTimeOffset? OldestActiveEnqueuedAt = null,
    DateTimeOffset? LastSettledAt = null,
    bool? RequiresSession = null,
    string? Status = null
);
